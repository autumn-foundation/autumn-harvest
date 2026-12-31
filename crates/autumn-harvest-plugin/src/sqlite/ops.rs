//! The schedule and retention admin routes on SQLite (issue #2471).
//!
//! Each route keeps its Postgres path, status codes and field names. A create
//! and a patch take the Postgres body, with the same validation.
//!
//! - A schedule is keyed by its workflow name. Its `{id}` is a UUID v5 of
//!   that name, so a client can keep the id that a list gave it.
//! - A read uses the read-only connection. A write runs on the driver task.
//! - A `queue_name` is stored, as on Postgres. Each run of the schedule
//!   runs on it.
//! - A `PATCH` of a code schedule sets an operator override (issue #2390).
//!   A `PATCH` of an API schedule edits it in place, as on Postgres.
//! - Each write adds one audit row, as on Postgres.

// An audit route label such as `PATCH /admin/schedules/{id}` names an axum
// path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{
    OP_RETENTION_RUN_NOW, OP_SCHEDULE_CREATE, OP_SCHEDULE_DELETE, OP_SCHEDULE_PAUSE,
    OP_SCHEDULE_RESUME, OP_SCHEDULE_TRIGGER, OP_SCHEDULE_UPDATE, STATUS_FAILED, STATUS_SUCCEEDED,
    TARGET_RETENTION, TARGET_SCHEDULE,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::policy::{
    CatchupPolicy, OverlapPolicy, Schedule, SkipPolicy, WorkflowSchedule,
};
use autumn_harvest::schedule_patch::WorkflowSchedulePatch;
use autumn_harvest_sqlite::{BackfillLog, ScheduleSummary, ScheduleTrigger, SqliteError};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::api::{ApiState, map_error};
use super::forwarded::Rendered;
use super::front::Forward;
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::HarvestApiState;

/// The schedule and retention routes. The #1802 gate of the caller covers
/// the writes. Trigger and retention need harvest admin, as on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/admin/schedules", get(list))
        .route("/admin/schedules/workflow", post(create))
        .route(
            "/admin/schedules/{id}",
            get(get_one).patch(patch).delete(delete),
        )
        .route("/admin/schedules/{id}/pause", post(pause))
        .route("/admin/schedules/{id}/resume", post(resume))
        .route(
            "/admin/schedules/{id}/trigger",
            post(trigger).route_layer(admin.clone()),
        )
        .route(
            "/admin/retention",
            get(retention_status).route_layer(admin.clone()),
        )
        .route("/admin/retention/run-now", post(run_now).route_layer(admin))
}

// ── Shapes ───────────────────────────────────────────────────────────────────

/// One schedule in the Postgres `ScheduleEntry` shape.
///
/// It carries a subset of the Postgres fields. Each value comes from the
/// stored schedule. The other Postgres fields are left out.
#[derive(Debug, Serialize)]
#[allow(clippy::struct_field_names)]
struct Entry {
    id: uuid::Uuid,
    kind: &'static str,
    name: String,
    schedule_expr: String,
    timezone: String,
    is_paused: bool,
    pause_reason: Option<String>,
    next_run_at: Option<Timestamp>,
    last_run_at: Option<Timestamp>,
    max_active_runs: u32,
    catchup: bool,
    last_backfill: Option<LastBackfill>,
    workflow_input: Value,
    jitter_secs: u64,
    overlap_policy: &'static str,
    buffered_count: usize,
    buffer_all_max: u32,
    calendar_name: Option<String>,
    skip_policy: &'static str,
    consecutive_failure_limit: Option<u32>,
    consecutive_failure_count: u32,
    auto_paused_at: Option<Timestamp>,
    end_at: Option<Timestamp>,
    max_runs: Option<u32>,
    runs_started: u32,
    remaining_runs: Option<i32>,
    exhausted_at: Option<Timestamp>,
    exhausted_reason: Option<String>,
    catchup_policy_effective: &'static str,
    catchup_window_secs: Option<i64>,
    catchup_dropped_last_recovery: u64,
    last_catchup_at: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_policy: Option<autumn_harvest::RetryPolicy>,
}

/// The newest backfill of a schedule, in the Postgres `BackfillSummary`
/// shape.
#[derive(Debug, Serialize)]
struct LastBackfill {
    id: uuid::Uuid,
    actor: String,
    from: Timestamp,
    to: Timestamp,
    dry_run: bool,
    total: i64,
    dispatched: i64,
    skipped: i64,
    failed: i64,
    status: String,
    error_summary: Option<String>,
    started_at: Timestamp,
    completed_at: Option<Timestamp>,
}

impl LastBackfill {
    fn of(log: &BackfillLog) -> Self {
        Self {
            id: log.id,
            actor: log.actor.clone(),
            from: log.from,
            to: log.to,
            dry_run: log.dry_run,
            total: log.total,
            dispatched: log.dispatched,
            skipped: log.skipped,
            failed: log.failed,
            status: log.status.clone(),
            error_summary: log.error_summary.clone(),
            started_at: log.started_at,
            completed_at: log.completed_at,
        }
    }
}

impl Entry {
    /// The entry of `row` with the id `id`, and with the newest of the
    /// backfill rows `logs`.
    fn of(row: &ScheduleSummary, logs: &[BackfillLog], id: uuid::Uuid) -> Self {
        let (schedule_expr, timezone) = expr_of(&row.schedule);
        // A DAG schedule reports its kind and the DAG name, as on Postgres.
        // The id keeps the workflow name, so it is the same in each read.
        let (kind, name) = row.dag_name.as_ref().map_or_else(
            || ("workflow", row.workflow_name.clone()),
            |dag| ("dag", dag.clone()),
        );
        Self {
            id,
            kind,
            name,
            schedule_expr,
            timezone,
            is_paused: row.paused,
            pause_reason: row.pause_reason.clone(),
            next_run_at: row.next_run_at,
            last_run_at: row.last_run_at,
            max_active_runs: row.max_active_runs,
            catchup: row.catchup,
            last_backfill: logs
                .iter()
                .find(|log| log.schedule_name == row.workflow_name)
                .map(LastBackfill::of),
            workflow_input: row.input.clone(),
            jitter_secs: row.jitter.as_secs(),
            overlap_policy: row.overlap_policy.as_str(),
            buffered_count: row.buffered_runs.len(),
            buffer_all_max: row.buffer_all_max,
            calendar_name: row.calendar.clone(),
            skip_policy: row.skip_policy.as_str(),
            consecutive_failure_limit: row.consecutive_failure_limit,
            consecutive_failure_count: row.consecutive_failure_count,
            auto_paused_at: row.auto_paused_at,
            end_at: row.end_at,
            max_runs: row.max_runs,
            runs_started: row.runs_started,
            remaining_runs: crate::api::schedule_remaining_runs(
                row.max_runs.map(saturating_i32),
                saturating_i32(row.runs_started),
            ),
            exhausted_at: row.exhausted_at,
            exhausted_reason: row.exhausted_reason.clone(),
            catchup_policy_effective: row.catchup_policy.as_str(),
            catchup_window_secs: match row.catchup_policy {
                CatchupPolicy::Window(window) => Some(secs_of(window)),
                _ => None,
            },
            catchup_dropped_last_recovery: row.last_catchup_dropped,
            last_catchup_at: row.last_catchup_at,
            retry_policy: row.retry_policy.clone(),
        }
    }
}

/// The stored expression and the time zone of `schedule`, as on Postgres.
pub(super) fn expr_of(schedule: &Schedule) -> (String, String) {
    let utc = || "UTC".to_owned();
    match schedule {
        Schedule::Cron(expr) => (format!("cron:{expr}"), utc()),
        Schedule::CronInTimezone { expr, tz } => (format!("cron_tz:{tz}:{expr}"), tz.clone()),
        Schedule::Interval(every) => (format!("interval:{}", every.as_secs()), utc()),
        Schedule::Manual => ("manual".to_owned(), utc()),
    }
}

/// `PATCH /admin/schedules/{id}`, in the Postgres shape. An absent field
/// keeps its value, and an explicit `null` clears a nullable field.
type PatchBody = crate::api::UpdateWorkflowScheduleRequest;

/// The new cadence of `request`, or `None` when it keeps the stored one.
///
/// An expression with no `timezone` keeps the stored time zone, as on
/// Postgres. A `cron_tz:` expression names its own.
fn patched_cadence(
    request: &PatchBody,
    stored: &Schedule,
) -> Result<Option<Schedule>, AutumnError> {
    let stored_tz = match stored {
        Schedule::CronInTimezone { tz, .. } => tz.as_str(),
        _ => "UTC",
    };
    match (&request.schedule_expr, &request.timezone) {
        (Some(expr), tz) => parse_expr(expr, tz.as_deref().unwrap_or(stored_tz)).map(Some),
        // A time zone alone re-anchors a stored cron, as on Postgres.
        (None, Some(tz)) => Ok(match stored {
            Schedule::Cron(expr) | Schedule::CronInTimezone { expr, .. } => {
                Some(parse_expr(&format!("cron:{expr}"), tz)?)
            }
            Schedule::Interval(_) | Schedule::Manual => None,
        }),
        (None, None) => Ok(None),
    }
}

/// The new catch-up policy of `request`, with the Postgres window merge.
///
/// A mode takes the window of the request, else the stored window. A
/// window alone re-windows a stored `window` policy, and is otherwise
/// ignored.
#[allow(clippy::option_option)]
fn patched_catchup(
    request: &PatchBody,
    stored: Option<CatchupPolicy>,
) -> Result<Option<Option<CatchupPolicy>>, AutumnError> {
    let stored_window = match stored {
        Some(CatchupPolicy::Window(window)) => Some(window),
        _ => None,
    };
    match (&request.catchup_policy, request.catchup_window_secs) {
        (Some(Some(mode)), window) => {
            let window = window.or_else(|| stored_window.map(secs_of));
            parse_catchup(mode, window).map(|policy| Some(Some(policy)))
        }
        (Some(None), _) => Ok(Some(None)),
        (None, Some(window)) if stored_window.is_some() => {
            CatchupPolicy::from_user_input("window", Some(window))
                .map(|policy| Some(Some(policy)))
                .map_err(|value| {
                    AutumnError::bad_request_msg(format!(
                        "invalid catchup_window_secs for stored 'window' catchup policy: '{value}'"
                    ))
                })
        }
        (None, _) => Ok(None),
    }
}

/// A count as the `i32` of a Postgres column.
fn saturating_i32(count: u32) -> i32 {
    i32::try_from(count).unwrap_or(i32::MAX)
}

/// A window length in whole seconds, as the Postgres column stores it.
fn secs_of(window: std::time::Duration) -> i64 {
    i64::try_from(window.as_secs()).unwrap_or(i64::MAX)
}

/// The override fields of `request`, resolved against `stored`.
///
/// It validates each field as the Postgres patch does, before any write.
fn patch_of(
    request: &PatchBody,
    stored: &ScheduleSummary,
) -> Result<WorkflowSchedulePatch, AutumnError> {
    Ok(WorkflowSchedulePatch {
        schedule: patched_cadence(request, &stored.schedule)?,
        input: request.input.clone(),
        queue_name: request.queue_name.clone(),
        catchup: request.catchup,
        max_active_runs: request.max_active_runs,
        jitter: request.jitter_secs.map(std::time::Duration::from_secs),
        overlap_policy: request
            .overlap_policy
            .as_deref()
            .map(parse_overlap)
            .transpose()?,
        buffer_all_max: request.buffer_all_max,
        calendar: request.calendar.clone(),
        skip_policy: request.skip_policy.as_deref().map(parse_skip).transpose()?,
        consecutive_failure_limit: request.consecutive_failure_limit,
        end_at: request.end_at,
        // A run budget of zero means no budget, as on Postgres.
        max_runs: request.max_runs.map(|inner| inner.filter(|&n| n > 0)),
        catchup_policy: patched_catchup(request, stored.config.catchup_policy)?,
        retry_policy: request.retry_policy.clone(),
    })
}

/// `POST /admin/schedules/{id}/pause` and `/resume`.
#[derive(Debug, Default, Deserialize)]
struct ReasonBody {
    #[serde(default)]
    reason: Option<String>,
}

/// Delete the API schedule `name`, whose id is `id`. A code schedule is a
/// `400`, because the next boot would upsert it again, as on Postgres.
pub(super) async fn delete_api_schedule(
    handle: &HarvestSqlite,
    id: &str,
    name: String,
) -> Result<(), AutumnError> {
    if is_code_schedule(handle, &name) {
        return Err(AutumnError::bad_request_msg(format!(
            "schedule {id} is managed by the in-process workflow schedule catalog \
             (HarvestPlugin::workflow_schedule); remove it from code, or pause it"
        )));
    }
    settle(handle.forward(DeleteSchedule { name }).await)
}

/// `POST /admin/schedules/{id}/trigger`. Its `reason` is read by no one,
/// as on Postgres, where only the audit trail keeps the route.
#[derive(Debug, Default, Deserialize)]
struct TriggerBody {
    #[serde(default)]
    overlap_policy: Option<String>,
}

#[derive(Deserialize)]
struct IdParams {
    id: String,
}

// ── Helpers ──────────────────────────────────────────────────────────────────

fn parse_expr(expr: &str, timezone: &str) -> Result<Schedule, AutumnError> {
    crate::api::parse_schedule_expr_with_tz(expr, timezone)
        .map_err(|error| AutumnError::bad_request_msg(format!("invalid schedule_expr: {error}")))
}

fn parse_overlap(raw: &str) -> Result<OverlapPolicy, AutumnError> {
    OverlapPolicy::from_user_input(raw).map_err(|value| {
        AutumnError::bad_request_msg(format!(
            "invalid overlap_policy '{value}'; valid values: {}",
            OverlapPolicy::VALID_VALUES
        ))
    })
}

fn parse_skip(raw: &str) -> Result<SkipPolicy, AutumnError> {
    SkipPolicy::from_user_input(raw).map_err(|value| {
        AutumnError::bad_request_msg(format!(
            "invalid skip_policy '{value}'; valid values: skip, run_next_business_day, \
             run_prev_business_day"
        ))
    })
}

fn parse_catchup(mode: &str, window_secs: Option<i64>) -> Result<CatchupPolicy, AutumnError> {
    CatchupPolicy::from_user_input(mode, window_secs).map_err(|value| {
        AutumnError::bad_request_msg(format!(
            "invalid catchup_policy '{value}'; valid values: skip_all, most_recent, window, \
             unbounded"
        ))
    })
}

/// Refuse a calendar that does not exist, with the Postgres `400`.
///
/// It runs on the driver task, in the job that writes the schedule. A
/// delete of the calendar then cannot come between the check and the write.
fn check_calendar(
    runtime: &autumn_harvest_sqlite::SqliteRuntime,
    calendar: Option<&str>,
) -> Result<(), AutumnError> {
    let Some(name) = calendar else {
        return Ok(());
    };
    match runtime.calendar(name) {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(AutumnError::bad_request_msg(format!(
            "calendar '{name}' not found; create it first with POST /calendars"
        ))),
        Err(error) => Err(schedule_error(error.into())),
    }
}

/// A schedule error. A refused field or an invalid value is a `400`.
fn schedule_error(error: HarvestSqliteError) -> AutumnError {
    match error {
        HarvestSqliteError::Sqlite(
            error @ (SqliteError::Unsupported(_) | SqliteError::InvalidSchedule(_)),
        ) => AutumnError::bad_request_msg(error.to_string()),
        other => map_error(other),
    }
}

/// A JSON body that may be empty. An empty body is `T::default()`.
fn optional_body<T: Default + for<'de> Deserialize<'de>>(body: &Bytes) -> Result<T, AutumnError> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(body)
        .map_err(|error| AutumnError::bad_request_msg(format!("invalid request body: {error}")))
}

/// Every schedule, read off the driver. The owner of a slot of another
/// host answers the read.
async fn load_all(handle: &HarvestSqlite) -> Result<Vec<ScheduleSummary>, AutumnError> {
    if handle.is_of_another_host() {
        return super::owned_reads::schedule_file(handle)
            .await
            .map(|file| file.schedules)
            .map_err(map_error);
    }
    handle
        .read(autumn_harvest_sqlite::SqliteReader::list_schedules)
        .await
        .map_err(map_error)
}

/// The schedule of `{id}`. A malformed id is a `400`, an unknown one `404`.
async fn load_one(handle: &HarvestSqlite, raw: &str) -> Result<ScheduleSummary, AutumnError> {
    let id = raw
        .parse::<uuid::Uuid>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid schedule id '{raw}'")))?;
    // The owner of a slot of another host answers the read.
    super::owned_reads::schedule_file(handle)
        .await
        .map_err(map_error)?
        .find(id)
        .cloned()
        .ok_or_else(|| AutumnError::not_found_msg(format!("schedule {id}")))
}

/// The newest backfill of each schedule, read off the driver. The owner of
/// a slot of another host answers the read.
async fn load_backfills(handle: &HarvestSqlite) -> Result<Vec<BackfillLog>, AutumnError> {
    if handle.is_of_another_host() {
        return super::owned_reads::schedule_file(handle)
            .await
            .map(|file| file.backfills)
            .map_err(map_error);
    }
    handle
        .read(autumn_harvest_sqlite::SqliteReader::last_backfills)
        .await
        .map_err(map_error)
}

/// The entry of `workflow_name` after a write.
async fn entry_of(handle: &HarvestSqlite, workflow_name: &str) -> Result<Json<Value>, AutumnError> {
    let row = load_all(handle)
        .await?
        .into_iter()
        .find(|row| row.workflow_name == workflow_name)
        .ok_or_else(|| AutumnError::not_found_msg(format!("schedule {workflow_name}")))?;
    let logs = load_backfills(handle).await?;
    let id = handle.schedule_id(&row.workflow_name);
    Ok(Json(json!(Entry::of(&row, &logs, id))))
}

/// The parts of one audit row.
#[derive(Clone, Copy)]
pub(super) struct Audit<'a> {
    pub(super) operation: &'a str,
    pub(super) target_type: &'a str,
    pub(super) target_id: Option<&'a str>,
    pub(super) route: &'a str,
}

/// `POST /admin/x` on tenant `acme` gives `POST /tenants/acme/admin/x`.
pub(super) fn tenant_route(route: &str, tenant: Option<&str>) -> String {
    match (tenant, route.split_once(' ')) {
        (Some(tenant), Some((method, path))) => format!("{method} /tenants/{tenant}{path}"),
        _ => route.to_owned(),
    }
}

/// Whether `workflow_name` is a code schedule of this Harvest.
///
/// The control file and each slot file upsert the code schedules on open. A
/// tenant file upserts none, so a tenant schedule of the same name is an API
/// schedule. A slot key has no tenant.
fn is_code_schedule(handle: &HarvestSqlite, workflow_name: &str) -> bool {
    let tenant_file = handle.tenant().is_some_and(|key| key.tenant().is_some());
    !tenant_file && handle.catalog().code_schedules.contains(workflow_name)
}

/// The error text of a failed route, for its audit row.
fn failure<T>(outcome: &Result<T, AutumnError>) -> Option<String> {
    outcome.as_ref().err().map(ToString::to_string)
}

/// Write one audit row, best effort, as the Postgres schedule routes do.
///
/// All rows go to the control store. A tenant route names its tenant in
/// the route, because a schedule id is the same in every tenant.
pub(super) async fn audit(
    state: &ApiState,
    headers: &HeaderMap,
    row: &Audit<'_>,
    error: Option<String>,
) {
    let status = if error.is_some() {
        STATUS_FAILED
    } else {
        STATUS_SUCCEEDED
    };
    audit_row(state, headers, row, status, error.as_deref(), None).await;
}

/// Write one audit row with an explicit status, summary and shard, best
/// effort.
///
/// A queue or activity hold keeps its reason in the summary of a row that
/// succeeded, as on Postgres. A queue pause names its `shard_id` too.
pub(super) async fn audit_row(
    state: &ApiState,
    headers: &HeaderMap,
    row: &Audit<'_>,
    status: &str,
    summary: Option<&str>,
    shard_id: Option<i32>,
) {
    let outcome = AuditOutcome {
        status,
        summary,
        shard_id,
        ..AuditOutcome::default()
    };
    audit_outcome(state, headers, row, &outcome).await;
}

/// The outcome fields of one audit row.
#[derive(Default)]
pub(super) struct AuditOutcome<'a> {
    /// `succeeded` or `failed`.
    pub(super) status: &'a str,
    /// The error summary, or the reason of a hold.
    pub(super) summary: Option<&'a str>,
    /// The shard of the row, if the route names one.
    pub(super) shard_id: Option<i32>,
    /// The idempotency key of the request, if the route records one.
    pub(super) idempotency_key: Option<&'a str>,
    /// The actor in place of the header actor, if the route names one.
    pub(super) actor: Option<&'a str>,
    /// The source in place of the header source, if the route names one.
    /// A Vantage form post records `ui`, as on Postgres.
    pub(super) source: Option<&'a str>,
}

/// Write one audit row with each outcome field, best effort.
///
/// A batch submission records its idempotency key. A DAG run retry records
/// its operator as the actor of an anonymous call, as on Postgres.
pub(super) async fn audit_outcome(
    state: &ApiState,
    headers: &HeaderMap,
    row: &Audit<'_>,
    outcome: &AuditOutcome<'_>,
) {
    if let Err(error) = try_audit_outcome(state, headers, row, outcome).await {
        tracing::warn!(%error, operation = row.operation, "audit row not written");
    }
}

/// Write one audit row with each outcome field, and return the error of a
/// failed write.
///
/// A tenant route names its tenant in the route. An app with no auth store
/// writes no row, and that is not an error.
///
/// # Errors
///
/// Returns the text of the store error when the row is not written.
pub(super) async fn try_audit_outcome(
    state: &ApiState,
    headers: &HeaderMap,
    row: &Audit<'_>,
    outcome: &AuditOutcome<'_>,
) -> Result<(), String> {
    let tenant = state
        .handle()
        .ok()
        .and_then(|handle| handle.tenant().map(ToString::to_string));
    let route = tenant_route(row.route, tenant.as_deref());
    let row = Audit {
        route: &route,
        ..*row
    };
    insert_audit(&state.flags, headers, &row, outcome).await
}

/// Write one audit row to the control store, with the route of `row` as
/// it is.
///
/// A webhook or connector start calls it with no request file. Its row
/// names the Postgres route that the trigger calls.
///
/// # Errors
///
/// Returns the text of the store error when the row is not written.
pub(super) async fn insert_audit(
    flags: &HarvestApiState,
    headers: &HeaderMap,
    row: &Audit<'_>,
    outcome: &AuditOutcome<'_>,
) -> Result<(), String> {
    let Some(store) = flags.auth_store() else {
        return Ok(());
    };
    let (header_actor, source, request_id) = crate::api::audit_context(headers, flags);
    let actor = outcome.actor.map_or(header_actor, ToOwned::to_owned);
    let source = outcome.source.map_or(source, ToOwned::to_owned);
    let record = NewAuditRecord {
        actor: &actor,
        operation: row.operation,
        target_type: row.target_type,
        target_id: row.target_id,
        route_or_command: row.route,
        request_id: request_id.as_deref(),
        idempotency_key: outcome.idempotency_key,
        status: outcome.status,
        error_summary: outcome.summary,
        shard_id: outcome.shard_id,
        source: &source,
    };
    let written = match store.session().await {
        Ok(mut session) => session.insert_audit(&record).await,
        Err(error) => Err(error),
    };
    written.map_err(|error| error.to_string())
}

/// The Postgres answer of a write whose `succeeded` audit row failed: `503`
/// with the store error. The write itself took effect.
pub(super) fn audit_failure(operation: &str, error: &str) -> AutumnError {
    tracing::error!(%error, operation, "audit insert failed");
    AutumnError::service_unavailable_msg(format!("audit insert failed: {error}"))
}

// ── Schedule routes ──────────────────────────────────────────────────────────

/// `GET /admin/schedules`. It reads each file, as Postgres reads each
/// shard, and sorts by name, then id. A complete list is a plain array. A
/// file that cannot be read gives the `partial` envelope.
async fn list(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    // A slot of another host answers through its owner.
    let files = super::fanout::observe_read(&state, |_| super::owned_reads::FileRead::Schedules {
        recent_decisions: 0,
    })
    .await;
    let observations =
        super::fanout::flat_rows(files, |_, file: super::owned_reads::ScheduleFile| {
            file.schedules
                .iter()
                .zip(&file.ids)
                .map(|(row, id)| Entry::of(row, &file.backfills, *id))
                .collect::<Vec<_>>()
        });
    let mut collected = crate::shard_fanout::collect_fanout_rows(observations);
    collected
        .rows
        .sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
    crate::api::fanout_list_json(
        "schedules",
        collected.rows,
        collected.status,
        &collected.unavailable_shards,
    )
}

async fn get_one(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    let row = load_one(&handle, &id).await?;
    let logs = load_backfills(&handle).await?;
    let id = handle.schedule_id(&row.workflow_name);
    Ok(Json(json!(Entry::of(&row, &logs, id))))
}

/// The route template of the schedule create route.
const CREATE_ROUTE: &str = "POST /admin/schedules/workflow";

/// `POST /admin/schedules/workflow`. It upserts, as on Postgres, and answers
/// `201`.
///
/// A schedule of a reserved workflow type gets `403` before the registry
/// check, as on Postgres (issue #2972). Each fire would start that type.
async fn create(
    State(state): State<ApiState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AutumnError> {
    if let Some(response) = refuse_reserved_schedule(&state, &headers, &body).await {
        return Ok(response);
    }
    let outcome = create_inner(&state, &body).await;
    let target = outcome.as_ref().ok().map(|(name, _)| name.clone());
    let row = Audit {
        operation: OP_SCHEDULE_CREATE,
        target_type: TARGET_SCHEDULE,
        target_id: target.as_deref(),
        route: CREATE_ROUTE,
    };
    audit(&state, &headers, &row, failure(&outcome)).await;
    let (_, entry) = outcome?;
    Ok((StatusCode::CREATED, entry).into_response())
}

/// `POST /admin/schedules/workflow` with a JSON body. A Vantage form calls
/// it, so the form and the route share one path.
#[cfg(feature = "stored-dags")]
pub async fn create_json(state: ApiState, headers: HeaderMap, body: Value) -> Response {
    match create(State(state), headers, Bytes::from(body.to_string())).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

/// The `403` of a create body that names a reserved workflow type.
///
/// It reads only `workflow_name`. A body that does not parse goes on to
/// `create_inner`, which answers its `400`.
async fn refuse_reserved_schedule(
    state: &ApiState,
    headers: &HeaderMap,
    body: &Bytes,
) -> Option<Response> {
    #[derive(Deserialize)]
    struct Named {
        workflow_name: String,
    }
    let Named { workflow_name } = serde_json::from_slice(body).ok()?;
    let caller = super::api::Caller::of(headers, state);
    let route = super::api::audit_route(state, CREATE_ROUTE);
    let refusal = crate::api::RefusalAudit {
        target_type: TARGET_SCHEDULE,
        ..caller.refusal(OP_SCHEDULE_CREATE, Some(&workflow_name), &route)
    };
    crate::api::refuse_reserved_workflow_type(&state.flags, &workflow_name, &refusal).await
}

async fn create_inner(
    state: &ApiState,
    body: &Bytes,
) -> Result<(String, Json<Value>), AutumnError> {
    let request: crate::api::CreateWorkflowScheduleRequest = serde_json::from_slice(body)
        .map_err(|error| AutumnError::bad_request_msg(format!("invalid request body: {error}")))?;
    let handle = state.handle()?;
    if handle.workflow_info(&request.workflow_name).is_none() {
        return Err(AutumnError::not_found_msg(format!(
            "workflow '{}' is not registered",
            request.workflow_name
        )));
    }
    let write = CreateSchedule {
        code: create_spec(&request)?,
        calendar: request.calendar.clone(),
    };
    settle(handle.forward(write).await)?;
    let entry = entry_of(&handle, &request.workflow_name).await?;
    Ok((request.workflow_name, entry))
}

/// The spec of a create body, validated in the Postgres order.
fn create_spec(
    request: &crate::api::CreateWorkflowScheduleRequest,
) -> Result<WorkflowSchedule, AutumnError> {
    let schedule = parse_expr(&request.schedule_expr, &request.timezone)?;
    let overlap_policy = parse_overlap(&request.overlap_policy)?;
    let skip_policy = parse_skip(&request.skip_policy)?;
    let catchup_policy = request
        .catchup_policy
        .as_deref()
        .map(|mode| parse_catchup(mode, request.catchup_window_secs))
        .transpose()?;
    let jitter = crate::api::requested_jitter(request.jitter_secs, &schedule);
    let mut code = WorkflowSchedule::new(request.workflow_name.clone(), schedule)
        .with_input(request.input.clone())
        .with_paused(request.paused);
    code.catchup = request.catchup;
    code.max_active_runs = request.max_active_runs;
    code.queue_name.clone_from(&request.queue_name);
    code.jitter = jitter;
    code.overlap_policy = overlap_policy;
    code.buffer_all_max = request.buffer_all_max;
    code.calendar.clone_from(&request.calendar);
    code.skip_policy = skip_policy;
    code.consecutive_failure_limit = request.consecutive_failure_limit;
    code.end_at = request.end_at;
    // A run budget of zero means no budget, as on Postgres.
    code.max_runs = request.max_runs.filter(|&n| n > 0);
    code.catchup_policy = catchup_policy;
    code.retry_policy.clone_from(&request.retry_policy);
    Ok(code)
}

/// The route of a schedule patch.
const PATCH_ROUTE: &str = "PATCH /admin/schedules/{id}";

/// `PATCH /admin/schedules/{id}`.
async fn patch(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AutumnError> {
    if let Some(response) = refuse_reserved_patch(&state, &id, &headers).await {
        return Ok(response);
    }
    let outcome = patch_inner(&state, &id, &headers, &body).await;
    let row = Audit {
        operation: OP_SCHEDULE_UPDATE,
        target_type: TARGET_SCHEDULE,
        target_id: Some(&id),
        route: PATCH_ROUTE,
    };
    audit(&state, &headers, &row, failure(&outcome)).await;
    outcome.map(IntoResponse::into_response)
}

/// The `403` of a patch of a stored schedule of a reserved type (issue #2972).
///
/// Only a code schedule can have such a type, because the create route
/// refuses one. The Postgres patch refuses it too. A schedule that does not
/// load goes on to `patch_inner`, which answers its own error.
async fn refuse_reserved_patch(
    state: &ApiState,
    id: &str,
    headers: &HeaderMap,
) -> Option<Response> {
    let handle = state.handle().ok()?;
    let stored = load_one(&handle, id).await.ok()?;
    let caller = super::api::Caller::of(headers, state);
    let route = super::api::audit_route(state, PATCH_ROUTE);
    let refusal = crate::api::RefusalAudit {
        target_type: TARGET_SCHEDULE,
        ..caller.refusal(OP_SCHEDULE_UPDATE, Some(id), &route)
    };
    crate::api::refuse_reserved_workflow_type(&state.flags, &stored.workflow_name, &refusal).await
}

async fn patch_inner(
    state: &ApiState,
    id: &str,
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<Json<Value>, AutumnError> {
    let request: PatchBody = optional_body(body)?;
    if request.workflow_name.is_some() {
        return Err(AutumnError::bad_request_msg(
            "workflow_name is not editable; create a new schedule to target a different workflow",
        ));
    }
    let handle = state.handle()?;
    let stored = load_one(&handle, id).await?;
    let name = stored.workflow_name.clone();
    let is_code = is_code_schedule(&handle, &name);
    crate::api::check_override_fields(
        &request,
        is_code.then_some(&stored.config),
        handle.schedule_id(&name),
    )
    .map_err(AutumnError::bad_request_msg)?;
    // Each field that derives from the stored row resolves inside the driver
    // job. Two overlapping requests then apply one after the other.
    let write = PatchSchedule {
        name: name.clone(),
        id: handle.schedule_id(&name),
        actor: is_code.then(|| state.flags.extract_actor(headers)),
        body: String::from_utf8_lossy(body).into_owned(),
    };
    settle(handle.forward(write).await)?;
    entry_of(&handle, &name).await
}

/// The stored row of `name`, read on the driver task. `id` names the
/// schedule in a `404`.
fn stored_row(
    runtime: &autumn_harvest_sqlite::SqliteRuntime,
    name: &str,
    id: uuid::Uuid,
) -> Result<ScheduleSummary, AutumnError> {
    runtime
        .list_schedules()
        .map_err(|error| schedule_error(error.into()))?
        .into_iter()
        .find(|row| row.workflow_name == name)
        .ok_or_else(|| AutumnError::not_found_msg(format!("schedule {id}")))
}

/// Edit an API schedule in place, on the driver task.
///
/// The read, the merge and the upsert run in one job. Two overlapping
/// `PATCH` requests then apply one after the other, so the second keeps
/// the fields that the first changed.
fn edit_in_place(
    runtime: &mut autumn_harvest_sqlite::SqliteRuntime,
    name: &str,
    id: uuid::Uuid,
    request: &PatchBody,
) -> Result<(), AutumnError> {
    let mut stored = stored_row(runtime, name, id)?;
    // The row keeps the stored input form. The upsert encodes the input, so
    // the merge takes the plain input.
    stored.config.input = runtime
        .decode_column(&stored.config.input)
        .map_err(|error| schedule_error(error.into()))?;
    let patch = patch_of(request, &stored)?;
    check_calendar(
        runtime,
        request.calendar.as_ref().and_then(Option::as_deref),
    )?;
    let mut code =
        autumn_harvest::schedule_patch::effective_workflow_schedule(&stored.config, &patch);
    code.paused = stored.paused;
    runtime
        .upsert_schedule(&code)
        .map_err(|error| schedule_error(error.into()))
}

/// Set or clear the operator override of a code schedule (issue #2390), on
/// the driver task.
///
/// The caller has run `check_override_fields`, so a clear comes alone. The
/// fields resolve against the row of this turn, as `edit_in_place` does.
/// The engine refuses a field it cannot override by name, before any write.
fn override_code(
    runtime: &mut autumn_harvest_sqlite::SqliteRuntime,
    name: &str,
    id: uuid::Uuid,
    request: &PatchBody,
    actor: &str,
) -> Result<(), AutumnError> {
    let to_http = |error: SqliteError| schedule_error(error.into());
    if request.clear_override {
        runtime.clear_schedule_override(name).map_err(to_http)?;
    }
    let stored = stored_row(runtime, name, id)?;
    let patch = patch_of(request, &stored)?;
    if autumn_harvest::schedule_patch::workflow_fields_are_empty(&patch) {
        return Ok(());
    }
    check_calendar(
        runtime,
        request.calendar.as_ref().and_then(Option::as_deref),
    )?;
    runtime
        .set_schedule_override(name, &patch, actor, request.reason.as_deref())
        .map(|_| ())
        .map_err(to_http)
}

async fn pause(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, AutumnError> {
    set_paused(&state, &id, &headers, &body, true).await
}

async fn resume(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, AutumnError> {
    set_paused(&state, &id, &headers, &body, false).await
}

/// Pause or resume. A pause stores its optional `reason`, as on Postgres.
/// A resume clears it.
async fn set_paused(
    state: &ApiState,
    id: &str,
    headers: &HeaderMap,
    body: &Bytes,
    paused: bool,
) -> Result<Json<Value>, AutumnError> {
    let outcome = async {
        let request: ReasonBody = optional_body(body)?;
        let handle = state.handle()?;
        let name = load_one(&handle, id).await?.workflow_name;
        let write = SetSchedulePaused {
            name,
            paused,
            reason: request.reason,
        };
        settle(handle.forward(write).await)
    }
    .await;
    let (operation, route) = if paused {
        (OP_SCHEDULE_PAUSE, "POST /admin/schedules/{id}/pause")
    } else {
        (OP_SCHEDULE_RESUME, "POST /admin/schedules/{id}/resume")
    };
    let row = Audit {
        operation,
        target_type: TARGET_SCHEDULE,
        target_id: Some(id),
        route,
    };
    audit(state, headers, &row, failure(&outcome)).await;
    outcome.map(|()| Json(json!({ "ok": true })))
}

async fn delete(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
) -> Result<Json<Value>, AutumnError> {
    let outcome = async {
        let handle = state.handle()?;
        let name = load_one(&handle, &id).await?.workflow_name;
        delete_api_schedule(&handle, &id, name).await
    }
    .await;
    let row = Audit {
        operation: OP_SCHEDULE_DELETE,
        target_type: TARGET_SCHEDULE,
        target_id: Some(&id),
        route: "DELETE /admin/schedules/{id}",
    };
    audit(&state, &headers, &row, failure(&outcome)).await;
    outcome.map(|()| Json(json!({ "ok": true })))
}

/// `POST /admin/schedules/{id}/trigger`. `?force=true` triggers a paused
/// schedule. A paused schedule without it is a `409`, as on Postgres. So is
/// a schedule past its `end_at` or at its `max_runs`.
async fn trigger(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, AutumnError> {
    let outcome = trigger_inner(&state, &id, query.as_deref(), &body).await;
    let row = Audit {
        operation: OP_SCHEDULE_TRIGGER,
        target_type: TARGET_SCHEDULE,
        target_id: Some(&id),
        route: "POST /admin/schedules/{id}/trigger",
    };
    audit(&state, &headers, &row, failure(&outcome)).await;
    outcome
}

async fn trigger_inner(
    state: &ApiState,
    id: &str,
    query: Option<&str>,
    body: &Bytes,
) -> Result<Json<Value>, AutumnError> {
    let force = force_of(query)?;
    let request: TriggerBody = optional_body(body)?;
    let overlap = request
        .overlap_policy
        .as_deref()
        .map(parse_overlap)
        .transpose()?;
    let handle = state.handle()?;
    let stored = load_one(&handle, id).await?;
    let name = stored.workflow_name.clone();
    let triggered_at = Timestamp::now();
    let write = TriggerSchedule {
        name,
        force,
        overlap,
    };
    let outcome = settle(handle.forward(write).await)?;
    let id = handle.schedule_id(&stored.workflow_name);
    match outcome {
        ScheduleTrigger::Fired {
            exec_id,
            workflow_id,
        } => Ok(Json(json!({
            "execution_id": exec_id.to_string(),
            "workflow_id": workflow_id,
            "triggered_at": triggered_at,
            "outcome": "fired",
        }))),
        ScheduleTrigger::SkippedOverlap { workflow_id } => Ok(Json(json!({
            "workflow_id": workflow_id,
            "triggered_at": triggered_at,
            "outcome": "skipped_overlap",
        }))),
        ScheduleTrigger::Deferred { workflow_id } => Ok(Json(json!({
            "workflow_id": workflow_id,
            "triggered_at": triggered_at,
            "outcome": "deferred",
        }))),
        ScheduleTrigger::Paused => Err(AutumnError::bad_request_msg(format!(
            "schedule {id} is paused; pass ?force=true to trigger a paused schedule"
        ))
        .with_status(StatusCode::CONFLICT)),
        ScheduleTrigger::Exhausted => Err(AutumnError::bad_request_msg(format!(
            "schedule {id} is exhausted (end_at or max_runs reached)"
        ))
        .with_status(StatusCode::CONFLICT)),
        _ => Err(AutumnError::internal_server_error_msg(
            "unknown schedule trigger outcome",
        )),
    }
}

/// The `force` query flag. Any other key is a `400`, so no flag is ignored.
fn force_of(query: Option<&str>) -> Result<bool, AutumnError> {
    let mut force = false;
    for pair in query
        .unwrap_or_default()
        .split('&')
        .filter(|p| !p.is_empty())
    {
        match pair.split_once('=').unwrap_or((pair, "")) {
            ("force", "true") => force = true,
            ("force", "false") => force = false,
            ("force", other) => {
                return Err(AutumnError::bad_request_msg(format!(
                    "invalid force '{other}'; use true or false"
                )));
            }
            (key, _) => {
                return Err(AutumnError::bad_request_msg(format!(
                    "not supported on the SQLite backend: query parameter {key} \
                     (autumn-harvest#2489)"
                )));
            }
        }
    }
    Ok(force)
}

// ── Retention routes ─────────────────────────────────────────────────────────

/// `GET /admin/retention`: the config and the last pass, in the Postgres
/// `RetentionStatus` shape. One file is one shard.
///
/// The driver of the file runs each pass and keeps its result in memory. A
/// front process runs no pass. So its body has no shard. With retention on,
/// it sets `placed_elsewhere`, as a Postgres process with no janitor does.
async fn retention_status(State(state): State<ApiState>) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    if !handle.is_front() {
        return Ok(Json(handle.retention().status()).into_response());
    }
    front_retention_status(handle.retention().status()).map(|body| Json(body).into_response())
}

/// The body of `GET /admin/retention` on a front, from the status `status`
/// of its own retention.
///
/// Postgres adds `placed_elsewhere` only when retention is on. With
/// retention off, no process runs a pass, so the body says nothing of
/// another process.
fn front_retention_status(
    mut status: autumn_harvest::retention::RetentionStatus,
) -> Result<Value, AutumnError> {
    status.per_shard.clear();
    let elsewhere = status.config.enabled();
    let mut body = serde_json::to_value(status)
        .map_err(|error| AutumnError::internal_server_error_msg(error.to_string()))?;
    if elsewhere && let Some(object) = body.as_object_mut() {
        object.insert("placed_elsewhere".to_owned(), Value::Bool(true));
    }
    Ok(body)
}

/// The summary of a refused `run-now`, as on Postgres. With retention off,
/// no process runs a pass.
const NO_RUNTIME_OWNER: &str = "no local retention runtime owner";

/// `POST /admin/retention/run-now`. It queues a pass, as on Postgres. The
/// driver runs it on its next turn. `GET /admin/retention` shows the result.
///
/// The Postgres pass reads every shard. So the call queues a pass on each
/// file of the request: each slot file and the control file in slot mode.
/// A slot with no file holds no run, so the call opens no missing file. A
/// front sends the call to the driver of each file. A slot of another host
/// gets the call through the inbox, and its owner queues the pass. With
/// retention off, the answer is `503` and a failed audit row, as on
/// Postgres.
async fn run_now(
    State(state): State<ApiState>,
    headers: HeaderMap,
) -> Result<Json<Value>, AutumnError> {
    let applied = super::fanout::write_every_file(&state, false, |_, handle| async move {
        handle.forward(RetentionRunNow {}).await
    })
    .await;
    let outcome = match applied.failed.into_iter().next() {
        Some((_, error)) => Err(map_error(error)),
        None => Ok(applied
            .per_shard
            .into_iter()
            .find_map(|(_, summary)| summary)),
    };
    let (summary, outcome) = match outcome {
        Ok(None) => (None, Ok(())),
        Ok(Some(summary)) => {
            let message = format!("retention run-now unavailable: {summary}");
            (
                Some(summary),
                Err(AutumnError::service_unavailable_msg(message)),
            )
        }
        Err(error) => (Some(error.to_string()), Err(error)),
    };
    let row = Audit {
        operation: OP_RETENTION_RUN_NOW,
        target_type: TARGET_RETENTION,
        target_id: None,
        route: "POST /admin/retention/run-now",
    };
    audit(&state, &headers, &row, summary).await;
    outcome.map(|()| Json(json!({ "ok": true })))
}

// ── Forwarded writes ─────────────────────────────────────────────────────────

/// The answer of a schedule write on the driver. A refusal crosses the
/// inbox with its status and its text.
type Settled<T> = Result<T, Rendered>;

/// The answer of the schedule write `outcome`. A failed send is the error
/// of the route.
pub(super) fn settle<T>(outcome: Result<Settled<T>, HarvestSqliteError>) -> Result<T, AutumnError> {
    outcome
        .map_err(schedule_error)?
        .map_err(Rendered::into_error)
}

/// Run the schedule job `job` on the driver of `file`.
async fn on_schedules<T: Send + 'static>(
    file: &HarvestSqlite,
    job: impl FnOnce(&mut autumn_harvest_sqlite::SqliteRuntime) -> Result<T, AutumnError>
    + Send
    + 'static,
) -> Result<Settled<T>, HarvestSqliteError> {
    let outcome = file.run(job).await?;
    Ok(outcome.map_err(|error| Rendered::of_error(&error)))
}

/// The upsert of a new API schedule. The schedule input is the payload of
/// no run, so the front removes the row once it holds the answer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSchedule {
    pub code: WorkflowSchedule,
    pub calendar: Option<String>,
}

impl Forward for CreateSchedule {
    type Output = Settled<()>;

    const MANY_RUNS: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { code, calendar } = self;
        on_schedules(file, move |runtime| {
            check_calendar(runtime, calendar.as_deref())?;
            runtime
                .upsert_schedule(&code)
                .map_err(|error| schedule_error(error.into()))
        })
        .await
    }
}

/// A patch of a schedule. `body` is the request body, which the route has
/// checked. `actor` is set for a code schedule, whose patch is an operator
/// override.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchSchedule {
    pub name: String,
    pub id: uuid::Uuid,
    pub actor: Option<String>,
    pub body: String,
}

impl Forward for PatchSchedule {
    type Output = Settled<()>;

    const MANY_RUNS: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            name,
            id,
            actor,
            body,
        } = self;
        // Each field that derives from the stored row resolves inside the
        // driver job. Two overlapping requests then apply one after the
        // other.
        on_schedules(file, move |runtime| {
            let request: PatchBody = optional_body(&Bytes::from(body))?;
            match actor {
                Some(actor) => override_code(runtime, &name, id, &request, &actor),
                None => edit_in_place(runtime, &name, id, &request),
            }
        })
        .await
    }
}

/// The pause or the resume of a schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetSchedulePaused {
    pub name: String,
    pub paused: bool,
    pub reason: Option<String>,
}

impl Forward for SetSchedulePaused {
    type Output = Settled<()>;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            name,
            paused,
            reason,
        } = self;
        on_schedules(file, move |runtime| {
            let outcome = if paused {
                runtime.pause_schedule_with_reason(&name, reason.as_deref())
            } else {
                runtime.resume_schedule(&name)
            };
            outcome.map_err(|error| schedule_error(error.into()))
        })
        .await
    }
}

/// The delete of an API schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteSchedule {
    pub name: String,
}

impl Forward for DeleteSchedule {
    type Output = Settled<()>;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { name } = self;
        on_schedules(file, move |runtime| {
            runtime
                .delete_schedule(&name)
                .map_err(|error| schedule_error(error.into()))
        })
        .await
    }
}

/// One fire of a schedule now.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriggerSchedule {
    pub name: String,
    pub force: bool,
    pub overlap: Option<OverlapPolicy>,
}

impl Forward for TriggerSchedule {
    type Output = Settled<ScheduleTrigger>;

    const CREATES_FILE: bool = true;

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        match output {
            Ok(ScheduleTrigger::Fired { exec_id, .. }) => Some(*exec_id),
            _ => None,
        }
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            name,
            force,
            overlap,
        } = self;
        on_schedules(file, move |runtime| {
            runtime
                .trigger_schedule(&name, force, overlap)
                .map_err(|error| schedule_error(error.into()))
        })
        .await
    }
}

/// A request for a retention pass. The driver of the file runs the pass.
/// The answer is the summary of a refusal: with retention off, no process
/// runs a pass.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionRunNow {}

impl Forward for RetentionRunNow {
    type Output = Option<String>;

    /// A missing slot file of another host holds no run, so its pass has
    /// nothing to do.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(None)
    }

    fn apply(
        self,
        file: &HarvestSqlite,
    ) -> impl Future<Output = Result<Self::Output, HarvestSqliteError>> + Send {
        let retention = file.retention();
        let refused = !retention.status().config.enabled();
        if !refused {
            retention.request();
        }
        std::future::ready(Ok(refused.then(|| NO_RUNTIME_OWNER.to_owned())))
    }
}

#[cfg(test)]
mod tests {
    // The `#[workflow]` macro needs an `async fn`.
    #![allow(clippy::unused_async)]

    use std::time::Duration;

    use autumn_harvest::prelude::{WorkflowContext, workflow};
    use autumn_harvest_sqlite::schedule_id;

    use super::*;

    /// A front adds `placed_elsewhere` only when retention is on, as a
    /// Postgres process with no janitor does. With retention off, no
    /// process runs a pass, so the body says nothing of another process.
    #[test]
    fn a_front_says_placed_elsewhere_only_when_retention_is_on() {
        use autumn_harvest::retention::{RetentionConfig, RetentionStatus, RetentionTickResult};

        let status = |config: RetentionConfig| RetentionStatus {
            config,
            per_shard: vec![RetentionTickResult::default()],
        };
        let on = RetentionConfig::default();
        assert!(on.enabled(), "the stock config keeps audit rows 90 days");
        let body = front_retention_status(status(on)).expect("a body");
        assert_eq!(body["placed_elsewhere"], true, "{body}");
        assert_eq!(body["per_shard"], json!([]), "{body}");

        let mut off = RetentionConfig {
            audit_retention_days: 0,
            schedule_decision_retention_days: 0,
            rate_limit_bucket_retention_secs: None,
            terminal_task_retention_secs: None,
            ..RetentionConfig::default()
        };
        off.partitions.enabled = false;
        assert!(!off.enabled(), "every horizon is off");
        let body = front_retention_status(status(off)).expect("a body");
        assert!(body.get("placed_elsewhere").is_none(), "{body}");
        assert_eq!(body["per_shard"], json!([]), "{body}");
    }

    #[test]
    fn a_schedule_id_is_stable_and_differs_by_name() {
        assert_eq!(schedule_id("tick"), schedule_id("tick"));
        assert_ne!(schedule_id("tick"), schedule_id("tock"));
        assert_eq!(schedule_id("tick").get_version_num(), 5);
    }

    #[test]
    fn the_expression_round_trips_the_postgres_form() {
        for (schedule, expr, tz) in [
            (Schedule::Cron("0 3 * * *".into()), "cron:0 3 * * *", "UTC"),
            (
                Schedule::CronInTimezone {
                    expr: "0 9 * * 1-5".into(),
                    tz: "Europe/London".into(),
                },
                "cron_tz:Europe/London:0 9 * * 1-5",
                "Europe/London",
            ),
            (
                Schedule::Interval(Duration::from_secs(90)),
                "interval:90",
                "UTC",
            ),
            (Schedule::Manual, "manual", "UTC"),
        ] {
            let (got, zone) = expr_of(&schedule);
            assert_eq!((got.as_str(), zone.as_str()), (expr, tz));
            let parsed = parse_expr(expr, "UTC").unwrap();
            assert_eq!(expr_of(&parsed).0, expr, "{expr} parses back");
        }
    }

    #[test]
    fn force_takes_true_or_false_and_refuses_other_keys() {
        assert!(!force_of(None).unwrap());
        assert!(force_of(Some("force=true")).unwrap());
        assert!(!force_of(Some("force=false")).unwrap());
        assert!(force_of(Some("force=yes")).is_err());
        assert!(force_of(Some("dry_run=true")).is_err());
    }

    /// The workflow of the patch case.
    #[workflow]
    async fn patched(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
        Ok(input)
    }

    /// An AES-256-GCM key with column encoding on. Each encode takes a new
    /// nonce, so a second encode of one value gives other bytes.
    fn aead_column_codecs() -> autumn_harvest::payload_codec::PayloadCodecs {
        use autumn_harvest::aead_codec::{AeadCodec, DataKey};
        let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
        let key = DataKey::from_bytes(&[0x5a; 32]).expect("key");
        AeadCodec::new("cc-k1", &key)
            .expect("codec")
            .register_with(&codecs)
            .expect("register");
        codecs.set_column_encoding(true);
        codecs
    }

    /// The stored input of the schedule of `name`, in its column form.
    fn stored_input(runtime: &autumn_harvest_sqlite::SqliteRuntime, name: &str) -> Value {
        runtime
            .list_schedules()
            .expect("list")
            .into_iter()
            .find(|row| row.workflow_name == name)
            .expect("the row")
            .input
    }

    /// Mirrors `a_schedule_patch_encodes_a_new_input_and_keeps_a_stored_one`.
    /// The `PATCH` of an API schedule edits the row in place.
    #[test]
    fn a_schedule_patch_encodes_a_new_input_and_keeps_a_stored_one() {
        let dir = tempfile::tempdir().expect("temp dir");
        let mut runtime = autumn_harvest_sqlite::SqliteRuntime::open(dir.path().join("harvest.db"))
            .expect("open");
        runtime
            .set_payload_codecs(aead_column_codecs())
            .expect("codecs");
        runtime.register_workflow(&patched_info());
        let schedule =
            WorkflowSchedule::new("patched", Schedule::Interval(Duration::from_secs(3600)))
                .with_input(json!({ "ssn": "cc-schedule-input-ssn-777" }));
        runtime.upsert_schedule(&schedule).expect("register");
        let id = schedule_id("patched");
        let before = stored_input(&runtime, "patched");
        assert!(
            autumn_harvest::payload_codec::is_codec_envelope(&before),
            "{before}"
        );

        // A patch without an input keeps the stored bytes.
        let request: PatchBody =
            serde_json::from_value(json!({ "max_active_runs": 3 })).expect("body");
        edit_in_place(&mut runtime, "patched", id, &request).expect("patch without input");
        assert_eq!(
            stored_input(&runtime, "patched"),
            before,
            "the stored envelope is not re-encoded"
        );

        // A patch with an input stores a new envelope.
        let new_secret = "cc-schedule-patched-ssn-888";
        let request: PatchBody =
            serde_json::from_value(json!({ "input": { "ssn": new_secret } })).expect("body");
        edit_in_place(&mut runtime, "patched", id, &request).expect("patch with input");
        let patched = stored_input(&runtime, "patched");
        assert!(
            autumn_harvest::payload_codec::is_codec_envelope(&patched),
            "{patched}"
        );
        assert!(!patched.to_string().contains(new_secret), "{patched}");
        assert_eq!(
            runtime.decode_column(&patched).expect("decode one layer"),
            json!({ "ssn": new_secret })
        );
    }

    /// A codec whose encode always fails, as a key service that is down
    /// would.
    struct DownEncoder;

    impl autumn_harvest::payload_codec::PayloadCodec for DownEncoder {
        fn codec_id(&self) -> &'static str {
            "down-encoder"
        }

        fn encode(
            &self,
            _raw: &[u8],
        ) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
            Err(autumn_harvest::payload_codec::CodecError(
                "the key service is down".to_owned(),
            ))
        }

        fn decode(
            &self,
            encoded: &[u8],
        ) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
            Ok(encoded.to_vec())
        }
    }

    /// Mirrors `a_patch_for_a_missing_schedule_reports_not_found_while_the_encoder_is_down`.
    /// A missing row is an outcome, not a codec error. The in-place edit and
    /// the operator override both answer 404.
    #[test]
    fn a_patch_for_a_missing_schedule_reports_not_found_while_the_encoder_is_down() {
        let dir = tempfile::tempdir().expect("temp dir");
        let mut runtime = autumn_harvest_sqlite::SqliteRuntime::open(dir.path().join("harvest.db"))
            .expect("open");
        let codecs = aead_column_codecs();
        codecs
            .register_key("down", std::sync::Arc::new(DownEncoder))
            .expect("register");
        codecs.set_active_key("down").expect("activate");
        runtime.set_payload_codecs(codecs).expect("codecs");
        runtime.register_workflow(&patched_info());
        let request: PatchBody =
            serde_json::from_value(json!({ "input": { "ssn": "cc-schedule-input-ssn-777" } }))
                .expect("body");

        let edit = edit_in_place(&mut runtime, "patched", uuid::Uuid::new_v4(), &request)
            .expect_err("no schedule exists");
        assert_eq!(edit.status(), StatusCode::NOT_FOUND, "{edit:?}");
        let held = override_code(
            &mut runtime,
            "patched",
            uuid::Uuid::new_v4(),
            &request,
            "ops",
        )
        .expect_err("no schedule exists");
        assert_eq!(held.status(), StatusCode::NOT_FOUND, "{held:?}");
    }
}
