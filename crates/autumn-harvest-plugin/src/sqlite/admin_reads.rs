//! The admin read models on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body:
//!
//! - `GET /openapi.json` serves the document of the Postgres API. It needs
//!   no admin, as on Postgres.
//! - `GET /admin/config` reports the configuration that the plugin started
//!   with, and the counts of the stored overrides.
//! - `GET /admin/overrides` lists each stored schedule, run-default and
//!   activity default override. The run-default and activity default
//!   overrides live in the control file, as they live on the default shard
//!   of Postgres.
//! - `GET /admin/preflight` checks the file, the driver and the auth posture.
//! - `GET /admin/usage` reports the usage of each group in a window.
//! - `GET /admin/codec/rotation` reports the progress of a codec key
//!   rotation.
//!
//! Each file is one shard, as `super::fanout` names it, so a fan-out body
//! names the shard of each file. The pure steps of the Postgres routes build
//! each body, so the two backends cannot drift on a field.

use std::time::Duration;

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::effective_config::{
    EffectiveConfigView, PayloadCapsView, PoolConfigView, ShardedInfo,
};
use autumn_harvest::schedule_override::OverrideSummary;
use autumn_harvest::usage::{UsageGroupBy, UsageShardRow};
use autumn_harvest_sqlite::{ScheduleOverrideRow, UsageQuery, UsageRow};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::middleware;
use axum::routing::get;
use serde_json::{Value, json};

use super::api::ApiState;
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::{EffectiveConfigResponse, HarvestApiState};
use crate::overrides_api::{
    OverridesView, ScheduleOverrideEntry, activity_default_entries, run_default_entries,
};
use crate::preflight::{PreflightCheckResult, PreflightReport, PreflightStatus, check};
use crate::shard_fanout::ShardObservation;
use crate::usage::{UsageParams, UsageResponse, build_usage_response};

/// The admin read routes. Each `/admin` route needs harvest admin, as on
/// Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/openapi.json", get(crate::openapi::get_openapi_document))
        .route("/admin/config", get(config).route_layer(admin.clone()))
        .route(
            "/admin/overrides",
            get(overrides).route_layer(admin.clone()),
        )
        .route(
            "/admin/preflight",
            get(preflight).route_layer(admin.clone()),
        )
        .route("/admin/usage", get(usage).route_layer(admin.clone()))
        .route(
            "/admin/codec/rotation",
            get(codec_rotation).route_layer(admin),
        )
}

/// `GET /admin/codec/rotation`, as on Postgres.
///
/// The route pins the active key once, before the read. So the body cannot
/// show a finished rotation beside a key that a concurrent flip set. It only
/// reads: it never rewrites a row and never moves the sweep. It reads each
/// file. A failed read reports its shard as unavailable, never as zero rows
/// remaining.
async fn codec_rotation(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let codecs = state.flags.payload_codecs();
    let active_key_id = codecs.active_key_id();
    let registered_key_ids = codecs.registered_key_ids();
    // A slot of another host answers through its owner, with the codecs
    // of that host. Each host of a fleet runs the same codec config. A file
    // on this volume reads through the read-only connection, so a file that
    // a sibling process drives reads too.
    let mut observations = Vec::new();
    let mut files = super::fanout::owner_files(&state);
    while let Some(super::fanout::ShardFile { shard_id, file }) = files.next().await {
        let progress = match file {
            Ok(Some(handle)) if handle.is_of_another_host() => {
                let read = super::owned_reads::FileRead::CodecRotation {
                    active_key_id: active_key_id.clone(),
                };
                super::owned_reads::read_maybe(&handle, read).await
            }
            Ok(Some(handle)) => {
                let (codecs, pinned) = (codecs.clone(), active_key_id.clone());
                handle
                    .read(move |reader| reader.codec_rotation_progress_against(&codecs, &pinned))
                    .await
                    .map(Some)
            }
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        };
        observations.push(match progress {
            Ok(progress) => ShardObservation {
                shard_id,
                rows: progress
                    .map(|progress| (shard_id, progress))
                    .into_iter()
                    .collect(),
                error: None,
            },
            Err(error) => ShardObservation {
                shard_id,
                rows: Vec::new(),
                error: Some(error.to_string()),
            },
        });
    }
    Ok(Json(crate::api::codec_rotation_report(
        &active_key_id,
        &registered_key_ids,
        observations,
    )))
}

/// The configuration view of a plugin that drives its files every `tick`.
///
/// Each file is one shard that one writer serves, so the pool has one
/// connection. `shard_ids` names the shard of each file. A lone file is
/// shard `0`, and slot mode names each slot and the control file.
pub(super) fn capture_config(
    worker: &WorkerConfig,
    caps: PayloadCapsView,
    tick: Duration,
    shard_ids: Vec<i32>,
) -> EffectiveConfigView {
    let configured = shard_ids.len() > 1;
    EffectiveConfigView::capture(
        worker,
        caps,
        &autumn_harvest::shard::ShardRouter::single(),
        PoolConfigView {
            worker_pool_max_connections: 1,
            shard_pool_count: 1,
        },
        tick,
        Some(ShardedInfo {
            configured,
            shard_count: if configured { shard_ids.len() } else { 0 },
            shard_ids,
        }),
        None,
    )
}

/// `GET /admin/config`, as on Postgres.
///
/// The `tls.stored` policy is the row of the control file. A failed read
/// gives `null`, as on Postgres. A failed override read counts the shard of
/// its file in `unavailable_shards`.
async fn config(
    State(state): State<ApiState>,
) -> Result<Json<EffectiveConfigResponse>, AutumnError> {
    let handle = state.handle()?;
    let view = handle.catalog().effective_config.clone().ok_or_else(|| {
        AutumnError::service_unavailable_msg("effective configuration not available")
    })?;
    let overrides = Some(collect_overrides(&state).await.counts());
    let stored = super::tls_policy::read_stored(&state.flags)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(error = %error, "the stored TLS key exchange policy is unreadable");
            None
        });
    Ok(Json(EffectiveConfigResponse {
        view: (*view).clone(),
        overrides,
        tls: crate::tls_policy_api::TlsPolicyView::current(stored),
    }))
}

/// `GET /admin/overrides`, as on Postgres.
///
/// A failed read names the shard of its file in `unavailable_shards`. It
/// never reads as an empty list.
async fn overrides(State(state): State<ApiState>) -> Result<Json<OverridesView>, AutumnError> {
    Ok(Json(collect_overrides(&state).await))
}

/// Every stored override of each file and of the control file.
///
/// The schedule overrides live in the file of each schedule. The run-default
/// and activity default overrides live in the control file. A failed read
/// names the shard of its file as unavailable, and the list keeps the rest,
/// as on Postgres.
async fn collect_overrides(state: &ApiState) -> OverridesView {
    let mut view = OverridesView {
        schedule_overrides: Vec::new(),
        run_default_overrides: Vec::new(),
        activity_default_overrides: Vec::new(),
        unavailable_shards: Vec::new(),
    };
    // A slot of another host answers through its owner.
    let rows =
        super::fanout::observe_read(state, |_| super::owned_reads::FileRead::ScheduleOverrides)
            .await;
    let observations = super::fanout::map_rows(rows, |shard, row| ScheduleOverrideEntry {
        shard_ids: vec![shard],
        summary: override_summary(row),
    });
    for observation in observations {
        match observation.error {
            Some(reason) => view.name_unavailable(observation.shard_id, reason),
            None => view.schedule_overrides.extend(observation.rows),
        }
    }
    // Postgres lists by kind, then name, then shards.
    view.schedule_overrides.sort_by(|a, b| {
        (&a.summary.kind, &a.summary.name, &a.shard_ids).cmp(&(
            &b.summary.kind,
            &b.summary.name,
            &b.shard_ids,
        ))
    });
    let control = super::fanout::request_shard(state);
    match super::type_defaults::stored_overrides(state).await {
        Ok(rows) => view.run_default_overrides = run_default_entries(rows),
        Err(error) => view.name_unavailable(control, error.to_string()),
    }
    match super::type_defaults::stored_activity_overrides(state).await {
        Ok(rows) => view.activity_default_overrides = activity_default_entries(rows),
        Err(error) => view.name_unavailable(control, error.to_string()),
    }
    view
}

/// The Postgres summary of one stored override.
///
/// The file stores the schedule as its serde form under `schedule`.
/// Postgres names it `schedule_expr` and stores its text form. So this step
/// converts it, and a client reads one shape from both backends.
fn override_summary(row: ScheduleOverrideRow) -> OverrideSummary {
    let mut fields = row.fields;
    if let Value::Object(map) = &mut fields
        && let Some(stored) = map.remove("schedule")
    {
        let expr = serde_json::from_value::<autumn_harvest::policy::Schedule>(stored.clone())
            .map_or(stored, |schedule| {
                Value::String(autumn_harvest::schedule_override::schedule_to_storage(
                    &schedule,
                ))
            });
        map.insert("schedule_expr".to_owned(), expr);
    }
    let (kind, name) = match row.dag_name {
        Some(dag) => ("dag", dag),
        None => ("workflow", row.workflow_name),
    };
    OverrideSummary {
        kind: kind.to_owned(),
        name,
        fields,
        reason: row.reason,
        updated_by: row.updated_by,
        created_at: row.created_at,
        updated_at: row.updated_at,
    }
}

/// `GET /admin/usage`, as on Postgres.
///
/// The window ceiling and the group cap are those of the builder. A window
/// past the ceiling is `400`. A report past the cap is `413`.
async fn usage(
    State(state): State<ApiState>,
    RawQuery(raw_query): RawQuery,
) -> Result<Json<UsageResponse>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let handle = state.handle()?;
    let (ceiling, max_groups) = handle.catalog().effective_config.as_ref().map_or_else(
        || {
            (
                autumn_harvest::usage::default_usage_window_ceiling(),
                autumn_harvest::usage::default_usage_max_groups(),
            )
        },
        |view| {
            (
                Duration::from_millis(view.payload_caps.usage_window_ceiling_ms),
                view.payload_caps.usage_max_groups,
            )
        },
    );
    let params = UsageParams::from_query_pairs(&pairs, jiff::Timestamp::now(), ceiling)
        .map_err(AutumnError::bad_request_msg)?;
    let query = UsageQuery {
        search_attr_key: match &params.group_by {
            UsageGroupBy::WorkflowName => None,
            UsageGroupBy::SearchAttr(key) => Some(key.clone()),
        },
        from: params.from,
        to: params.to,
        // One group past the cap, so the merge can tell an exact fit from an
        // overflow, as on Postgres.
        row_limit: max_groups.saturating_add(1),
    };
    // A slot of another host answers through its owner.
    let rows = super::fanout::observe_read(&state, |_| {
        super::owned_reads::FileRead::Usage(query.clone())
    })
    .await;
    let observations = super::fanout::map_rows(rows, |_, row| usage_shard_row(row));
    let response = build_usage_response(
        params.from,
        params.to,
        &params.group_by,
        observations,
        max_groups,
    )
    .map_err(|error| {
        AutumnError::bad_request_msg(error.to_string()).with_status(StatusCode::PAYLOAD_TOO_LARGE)
    })?;
    Ok(Json(response))
}

/// The Postgres row of one SQLite usage group.
fn usage_shard_row(row: UsageRow) -> UsageShardRow {
    UsageShardRow {
        group: row.group,
        workflow_starts: row.workflow_starts,
        completed: row.completed,
        failed: row.failed,
        cancelled: row.cancelled,
        timed_out: row.timed_out,
        activity_executions: row.activity_executions,
        activity_executions_failed: row.activity_executions_failed,
        activity_compute_seconds: row.activity_compute_seconds,
        llm_calls: row.llm_calls,
        llm_input_tokens: row.llm_input_tokens,
        llm_output_tokens: row.llm_output_tokens,
        llm_cost_usd_micros: row.llm_cost_usd_micros,
        llm_unpriced_calls: row.llm_unpriced_calls,
        llm_latency_ms: row.llm_latency_ms,
    }
}

/// `GET /admin/preflight`, as on Postgres.
///
/// The report has each check of the Postgres report, in the same order, and
/// the `writer_lock` check of the file. The checks that read the file run
/// under the Postgres budget. A check past it fails the report. The checks
/// that read only the registrations and the auth posture always run, so a
/// wedged file cannot hide them.
///
/// The checks read the file of the request. In a fleet or slot mode, each
/// other file is not read here.
async fn preflight(State(state): State<ApiState>) -> Result<Json<PreflightReport>, AutumnError> {
    let handle = state.handle()?;
    // The checks read the file of the request, as the shard of that file.
    // In slot mode the control route reads each slot file too.
    let shard = super::fanout::shard_of(&state, &handle);
    let api_reachability = api_reachability(&handle);
    let catalog_consistency = catalog_consistency(&handle);
    let retention_visibility =
        crate::preflight::retention_visibility_of(Some(&handle.retention().status().config));
    let admin_auth_boundary = crate::preflight::check_admin_auth_boundary(&state.flags);
    let file_checks = tokio::time::timeout(crate::preflight::DB_CHECK_BUDGET, async {
        let own = checks_of_file(&state, &handle, shard).await;
        let (others, skipped) = checks_of_slot_files(&state, shard).await;
        (own, others, skipped)
    })
    .await;
    let mut checks = vec![api_reachability];
    let (dlq, history_policy) = if let Ok((own, others, skipped)) = file_checks {
        let history_policy = own
            .driver
            .as_ref()
            .ok()
            .and_then(|facts| facts.as_ref().map(|facts| facts.history_policy));
        let merged = MergedChecks::of(own, others, &skipped);
        checks.extend([
            merged.migrations,
            merged.shards,
            merged.writer_lock,
            catalog_consistency,
            merged.schedules,
        ]);
        (Some(merged.dead_letters), history_policy)
    } else {
        checks.push(check(
            "file_checks",
            PreflightStatus::Fail,
            "the checks that read the Harvest file did not finish in the budget",
            Some("Check the disk of the Harvest file and the driver task of the plugin."),
            Vec::new(),
            json!({ "budget_secs": crate::preflight::DB_CHECK_BUDGET.as_secs() }),
        ));
        checks.push(catalog_consistency);
        (None, None)
    };
    checks.push(worker_coverage(&state, &handle, shard).await);
    checks.extend(dlq);
    checks.push(retention_visibility);
    checks.push(admin_auth_boundary);
    checks.push(history_ceiling(&state, &handle, history_policy));
    checks.push(crate::preflight::check_scanner_liveness());
    Ok(Json(crate::preflight::report_of(checks)))
}

/// The checks that read one Harvest file, and the facts of its driver.
struct FileChecks {
    migrations: PreflightCheckResult,
    shards: PreflightCheckResult,
    writer_lock: PreflightCheckResult,
    schedules: PreflightCheckResult,
    dead_letters: PreflightCheckResult,
    driver: Result<Option<DriverFacts>, String>,
}

/// Run the file checks on the file of `handle`, as the shard `shard`.
async fn checks_of_file(state: &ApiState, handle: &HarvestSqlite, shard: i32) -> FileChecks {
    let driver = driver_facts(handle).await;
    let (shards, writer_lock) = driver_checks(state, handle, shard, &driver).await;
    FileChecks {
        migrations: migrations(handle, shard).await,
        shards,
        writer_lock,
        schedules: schedule_resolvability(handle, shard, &driver).await,
        dead_letters: dlq_read_access(handle, shard).await,
        driver,
    }
}

/// Run the file checks on each slot file of a slot fleet, other than the
/// file of `own`. Outside slot mode, and on a slot route, there is none.
///
/// A slot with no file holds no row, so it has no check. A slot of another
/// host is skipped: its owner runs its checks. The skip names the slot. A
/// file that does not open is skipped with its error.
async fn checks_of_slot_files(
    state: &ApiState,
    own: i32,
) -> (Vec<FileChecks>, Vec<(i32, HarvestSqliteError)>) {
    let mut checked = Vec::new();
    let mut skipped = Vec::new();
    if !super::fanout::slot_mode(state) || super::api::request_file().is_some() {
        return (checked, skipped);
    }
    let mut files = super::fanout::files(state, false);
    while let Some(super::fanout::ShardFile { shard_id, file }) = files.next().await {
        if shard_id == own {
            continue;
        }
        match file {
            Ok(Some(handle)) => checked.push(checks_of_file(state, &handle, shard_id).await),
            Ok(None) => {}
            Err(error) => skipped.push((shard_id, error)),
        }
    }
    (checked, skipped)
}

/// One check of each name over the files of a preflight.
struct MergedChecks {
    migrations: PreflightCheckResult,
    shards: PreflightCheckResult,
    writer_lock: PreflightCheckResult,
    schedules: PreflightCheckResult,
    dead_letters: PreflightCheckResult,
}

impl MergedChecks {
    /// Merge the checks of `own` and of `others`, and add each skipped slot
    /// to the shard check.
    ///
    /// A slot of another host is a warning: its owner runs its checks. Any
    /// other skip fails the shard check, as an unreachable Postgres shard
    /// does.
    fn of(own: FileChecks, others: Vec<FileChecks>, skipped: &[(i32, HarvestSqliteError)]) -> Self {
        let mut files = vec![own];
        files.extend(others);
        let mut shards = Vec::new();
        let mut migrations = Vec::new();
        let mut writer_lock = Vec::new();
        let mut schedules = Vec::new();
        let mut dead_letters = Vec::new();
        for file in files {
            migrations.push(file.migrations);
            shards.push(file.shards);
            writer_lock.push(file.writer_lock);
            schedules.push(file.schedules);
            dead_letters.push(file.dead_letters);
        }
        shards.extend(
            skipped
                .iter()
                .map(|(shard, error)| skipped_shard(*shard, error)),
        );
        Self {
            migrations: merge_checks(migrations),
            shards: merge_checks(shards),
            writer_lock: merge_checks(writer_lock),
            schedules: merge_checks(schedules),
            dead_letters: merge_checks(dead_letters),
        }
    }
}

/// The shard check of a slot file that the preflight did not read.
fn skipped_shard(shard: i32, error: &HarvestSqliteError) -> PreflightCheckResult {
    let elsewhere = matches!(
        error,
        HarvestSqliteError::Fleet(autumn_web::db::fleet::FleetError::NotOwner { .. })
    );
    let (status, summary, remediation, row) = if elsewhere {
        (
            PreflightStatus::Warn,
            "another host owns one or more slot files; the preflight of that host checks them",
            "Run the preflight on the host that owns each slot.",
            "skipped",
        )
    } else {
        (
            PreflightStatus::Fail,
            "one or more configured shards are not readable and writable by the Harvest role",
            "Check the path, the disk and the permissions of the Harvest file.",
            "fail",
        )
    };
    check(
        "shard_availability",
        status,
        summary,
        Some(remediation),
        vec![shard],
        json!({ "shards": [{
            "shard_id": shard,
            "status": row,
            "readable": false,
            "writable": false,
            "error": error.to_string(),
        }] }),
    )
}

/// One check from the checks of one name, one for each file.
///
/// The status is the worst status. The summary, the remediation and the
/// details come from the first check with that status. The affected shards
/// join. When each check has a `shards` detail, the details hold every row.
/// `checks` is never empty: each preflight reads the file of the request.
fn merge_checks(mut checks: Vec<PreflightCheckResult>) -> PreflightCheckResult {
    let worst = checks
        .iter()
        .enumerate()
        .max_by_key(|(index, check)| (check.status.rank(), std::cmp::Reverse(*index)))
        .map_or(0, |(index, _)| index);
    let rows: Option<Vec<Value>> = checks
        .iter()
        .map(|check| {
            check
                .details
                .get("shards")
                .and_then(Value::as_array)
                .cloned()
        })
        .collect::<Option<Vec<_>>>()
        .map(|rows| rows.into_iter().flatten().collect());
    let mut affected: Vec<i32> = checks
        .iter()
        .flat_map(|check| check.affected_shards.iter().copied())
        .collect();
    affected.sort_unstable();
    affected.dedup();
    let mut merged = checks.swap_remove(worst);
    merged.affected_shards = affected;
    if let (Some(rows), Some(details)) = (rows, merged.details.as_object_mut()) {
        details.insert("shards".to_owned(), Value::Array(rows));
    }
    merged
}

/// What the driver of the file reports to the preflight.
struct DriverFacts {
    /// The write probe of the file. `Err` holds the refusal.
    write: Result<(), String>,
    /// Whether the driver fires due schedules.
    schedules_enabled: bool,
    /// The history policy of each drive.
    history_policy: autumn_harvest::WorkflowHistoryPolicy,
}

/// The facts of the local driver. `Ok(None)` for a front handle, which has
/// no driver here. `Err` holds the error of a driver that does not answer.
async fn driver_facts(handle: &HarvestSqlite) -> Result<Option<DriverFacts>, String> {
    if handle.is_front() {
        return Ok(None);
    }
    handle
        .run(|runtime| DriverFacts {
            write: runtime.probe_write().map_err(|error| error.to_string()),
            schedules_enabled: runtime.schedules_enabled(),
            history_policy: runtime.history_policy(),
        })
        .await
        .map(Some)
        .map_err(|error| error.to_string())
}

/// The registrations are consistent, by the Postgres rule.
///
/// A DAG that does not build cannot register, so each listed DAG builds.
fn catalog_consistency(handle: &HarvestSqlite) -> PreflightCheckResult {
    let catalog = handle.catalog();
    let definitions: Vec<(&str, autumn_harvest::DagDefinition)> = catalog
        .dags
        .iter()
        .filter_map(|dag| {
            dag.build_definition()
                .ok()
                .map(|definition| (dag.name, definition))
        })
        .collect();
    crate::preflight::catalog_consistency_of(&crate::preflight::CatalogFacts {
        workflows: catalog.workflows.iter().collect(),
        dags: definitions
            .iter()
            .map(|(name, definition)| (*name, definition.tasks()))
            .collect(),
        activities: catalog
            .activities
            .iter()
            .map(|(name, entry)| (name.as_str(), Some(entry.queue_name)))
            .collect(),
    })
}

/// One stored schedule, as the schedule check reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StoredSchedule {
    /// The workflow that the schedule starts.
    pub(super) workflow_name: String,
    /// The DAG that the schedule starts, if it starts one.
    pub(super) dag_name: Option<String>,
}

/// The inputs of the schedule check.
pub(super) struct ScheduleFacts<'a> {
    /// The workflow name of each code schedule.
    pub(super) code_schedules: Vec<&'a str>,
    /// Each schedule row of the file. A row of a code schedule is checked
    /// once, as a code schedule.
    pub(super) stored: Vec<StoredSchedule>,
    /// Whether the name is a registered workflow.
    pub(super) is_workflow: &'a dyn Fn(&str) -> bool,
    /// Whether the name is a registered DAG.
    pub(super) is_dag: &'a dyn Fn(&str) -> bool,
    /// Whether a driver fires the schedules of the file. `None` when this
    /// process cannot tell, as for a front, whose sibling drives the file.
    pub(super) scheduler_running: Option<bool>,
    /// The error of a schedule read that failed.
    pub(super) read_error: Option<&'static str>,
    /// The shard of the file.
    pub(super) shard: i32,
}

/// The `schedule_resolvability` check, by the Postgres rule: each schedule
/// names a registered workflow or DAG, and a driver fires them.
pub(super) fn schedule_resolvability_of(facts: &ScheduleFacts<'_>) -> PreflightCheckResult {
    let mut failures = Vec::new();
    let mut affected = Vec::new();
    for name in &facts.code_schedules {
        if !(facts.is_workflow)(name) {
            failures.push(json!({ "kind": "workflow", "name": name, "source": "runtime" }));
        }
    }
    let stored: Vec<&StoredSchedule> = facts
        .stored
        .iter()
        .filter(|row| !facts.code_schedules.contains(&row.workflow_name.as_str()))
        .collect();
    for row in &stored {
        let failure = row.dag_name.as_ref().map_or_else(
            || {
                (!(facts.is_workflow)(&row.workflow_name))
                    .then_some(("workflow", row.workflow_name.as_str()))
            },
            |dag| (!(facts.is_dag)(dag)).then_some(("dag", dag.as_str())),
        );
        if let Some((kind, name)) = failure {
            affected.push(facts.shard);
            failures.push(json!({
                "kind": kind,
                "name": name,
                "source": "database",
                "shard_id": facts.shard,
            }));
        }
    }
    let schedule_count = facts.code_schedules.len() + stored.len();
    if schedule_count > 0 && facts.scheduler_running == Some(false) {
        failures.push(json!({
            "kind": "scheduler",
            "name": "scheduler_path",
            "source": "runtime",
        }));
    }
    let read_failures: Vec<Value> = facts
        .read_error
        .map(|error| json!({ "shard_id": facts.shard, "error": error }))
        .into_iter()
        .collect();
    if !read_failures.is_empty() {
        affected.push(facts.shard);
    }
    let status = if failures.is_empty() && read_failures.is_empty() {
        PreflightStatus::Pass
    } else {
        PreflightStatus::Fail
    };
    check(
        "schedule_resolvability",
        status,
        if status == PreflightStatus::Pass {
            if schedule_count == 0 {
                "no registered schedules require scheduler coverage"
            } else {
                "registered schedules resolve to runtime registrations and scheduler coverage is available"
            }
        } else {
            "one or more registered schedules cannot be resolved or evaluated"
        },
        (status == PreflightStatus::Fail).then_some(
            "Register the missing workflow or DAG, or enable the scheduler path before deployment.",
        ),
        affected,
        json!({
            "runtime_schedule_count": facts.code_schedules.len(),
            "database_schedule_count": stored.len(),
            "scheduler": { "running": facts.scheduler_running },
            "failures": failures,
            "read_failures": read_failures,
        }),
    )
}

/// The schedules of the file resolve, and a driver fires them.
async fn schedule_resolvability(
    handle: &HarvestSqlite,
    shard: i32,
    driver: &Result<Option<DriverFacts>, String>,
) -> PreflightCheckResult {
    let rows = handle
        .read(autumn_harvest_sqlite::SqliteReader::list_schedules)
        .await;
    let read_error = rows.is_err().then_some("schedule table is not readable");
    let stored = rows
        .unwrap_or_default()
        .into_iter()
        .map(|row| StoredSchedule {
            workflow_name: row.workflow_name,
            dag_name: row.dag_name,
        })
        .collect();
    let catalog = handle.catalog();
    let is_workflow = |name: &str| catalog.workflows.iter().any(|info| info.name == name);
    let is_dag = |name: &str| catalog.dags.iter().any(|dag| dag.name == name);
    schedule_resolvability_of(&ScheduleFacts {
        code_schedules: catalog.code_schedules.iter().map(String::as_str).collect(),
        stored,
        is_workflow: &is_workflow,
        is_dag: &is_dag,
        scheduler_running: match driver {
            Ok(Some(facts)) => Some(facts.schedules_enabled),
            Ok(None) => None,
            Err(_) => Some(false),
        },
        read_error,
        shard,
    })
}

/// The hard history ceiling of the drives, by the Postgres rule.
///
/// A ceiling set on the API state wins, as on Postgres. Else the hard event
/// cap of the history policy of the driver is the ceiling. A front has no
/// driver here, so it reads the policy that each runtime opens with.
fn history_ceiling(
    state: &ApiState,
    handle: &HarvestSqlite,
    policy: Option<autumn_harvest::WorkflowHistoryPolicy>,
) -> PreflightCheckResult {
    let policy = policy.or_else(|| {
        handle
            .is_front()
            .then(autumn_harvest::WorkflowHistoryPolicy::default)
    });
    let ceiling = state
        .flags
        .max_workflow_history_events()
        .or_else(|| policy.and_then(autumn_harvest::WorkflowHistoryPolicy::event_hard_cap));
    crate::preflight::history_ceiling_of(
        ceiling,
        policy.map(autumn_harvest::WorkflowHistoryPolicy::continue_as_new_threshold),
    )
}

/// The API is up, and a driver serves the file.
fn api_reachability(handle: &HarvestSqlite) -> PreflightCheckResult {
    let catalog = handle.catalog();
    check(
        "api_reachability",
        PreflightStatus::Pass,
        "management API is reachable and a Harvest runtime snapshot is installed",
        None,
        Vec::new(),
        json!({
            "runtime_ready": true,
            "queues": queues(handle),
            "workflow_count": catalog.workflows.len(),
            "activity_count": catalog.activities.len(),
            "dag_count": catalog.dags.len(),
        }),
    )
}

/// The queues that the registered activities name, in order.
fn queues(handle: &HarvestSqlite) -> Vec<&'static str> {
    let queues: std::collections::BTreeSet<&'static str> = handle
        .catalog()
        .activities
        .values()
        .map(|entry| entry.queue_name)
        .collect();
    queues.into_iter().collect()
}

/// The file has each table of the current schema.
async fn migrations(handle: &HarvestSqlite, shard: i32) -> PreflightCheckResult {
    match handle
        .read(autumn_harvest_sqlite::SqliteReader::missing_schema_tables)
        .await
    {
        Ok(missing) if missing.is_empty() => check(
            "migrations",
            PreflightStatus::Pass,
            "the Harvest file has every table of the current schema",
            None,
            Vec::new(),
            json!({ "missing_tables": [] }),
        ),
        Ok(missing) => check(
            "migrations",
            PreflightStatus::Fail,
            "the Harvest file lacks tables of the current schema",
            Some("Open the file with this plugin version, so its runtime migrates it."),
            vec![shard],
            json!({ "missing_tables": missing }),
        ),
        Err(error) => check(
            "migrations",
            PreflightStatus::Fail,
            "the schema of the Harvest file could not be read",
            Some("Check the path and the permissions of the Harvest file."),
            vec![shard],
            json!({ "error": error.to_string() }),
        ),
    }
}

/// The process that holds the writer lock of the file of `handle`.
enum Writer {
    /// The driver of this process.
    Local,
    /// The worker of another process, which the registry names.
    Sibling(super::workers::FileDriver),
}

/// The holder of the writer lock of the file of `handle`, or the reason
/// that no process holds it.
///
/// The driver opens the file with the writer lock, and holds it while it
/// runs. So a job that a local driver runs proves the lock. A front handle
/// has no driver here. The worker registry then names the process whose
/// heartbeat drives the file, as the worker routes resolve it.
async fn writer_of(state: &ApiState, handle: &HarvestSqlite) -> Result<Writer, String> {
    if !handle.is_front() {
        return handle
            .run(|_runtime| ())
            .await
            .map(|()| Writer::Local)
            .map_err(|error| error.to_string());
    }
    super::workers::driver_of(state, handle.path())
        .await
        .map(Writer::Sibling)
        .ok_or_else(|| "no live process of this volume drives the Harvest file".to_owned())
}

/// The file reads, and its driver writes and holds the writer lock.
///
/// A local driver proves the write with a probe that rolls back, as the
/// Postgres check probes the write privileges of the role. A front writes
/// through the driver of its sibling, so the sibling proves it.
async fn driver_checks(
    state: &ApiState,
    handle: &HarvestSqlite,
    shard: i32,
    driver: &Result<Option<DriverFacts>, String>,
) -> (PreflightCheckResult, PreflightCheckResult) {
    let readable = handle
        .read(|reader| reader.missing_schema_tables().map(drop))
        .await;
    let writer = writer_of(state, handle).await;
    let read_error = readable.as_ref().err().map(ToString::to_string);
    let write_error = match (&writer, driver) {
        (Err(error), _) | (Ok(_), Err(error)) => Some(error.clone()),
        (
            Ok(_),
            Ok(Some(DriverFacts {
                write: Err(error), ..
            })),
        ) => Some(format!("the write probe failed: {error}")),
        (Ok(_), Ok(_)) => None,
    };
    let passed = read_error.is_none() && write_error.is_none();
    let status = if passed {
        PreflightStatus::Pass
    } else {
        PreflightStatus::Fail
    };
    let shards = check(
        "shard_availability",
        status,
        if passed {
            "every configured shard is readable and writable by the Harvest role"
        } else {
            "one or more configured shards are not readable and writable by the Harvest role"
        },
        (!passed).then_some(
            "Check the path, the disk, the mount and the permissions of the Harvest file.",
        ),
        if passed { Vec::new() } else { vec![shard] },
        json!({ "shards": [{
            "shard_id": shard,
            "status": if passed { "pass" } else { "fail" },
            "readable": read_error.is_none(),
            "writable": write_error.is_none(),
            "error": read_error.as_ref().or(write_error.as_ref()),
        }] }),
    );
    let writer_lock = match writer {
        Ok(Writer::Local) => check(
            "writer_lock",
            PreflightStatus::Pass,
            "the driver of this process holds the writer lock of the Harvest file",
            None,
            Vec::new(),
            json!({ "held": true }),
        ),
        Ok(Writer::Sibling(driver)) => check(
            "writer_lock",
            PreflightStatus::Pass,
            "the driver of another process on this volume holds the writer lock of the Harvest file",
            None,
            Vec::new(),
            json!({ "held": true, "holder": driver.worker_id }),
        ),
        Err(error) => check(
            "writer_lock",
            PreflightStatus::Fail,
            "the driver of the Harvest file does not answer",
            Some("Restart the app. One process may hold the writer lock of a file."),
            vec![shard],
            json!({ "held": false, "error": error }),
        ),
    };
    (shards, writer_lock)
}

/// The dead-letter table of the file reads, as on Postgres.
///
/// The probe reads one row of the table, then counts the rows. The detail
/// of the one shard holds the count, or the error of the failed read.
async fn dlq_read_access(handle: &HarvestSqlite, shard_id: i32) -> PreflightCheckResult {
    let count = handle
        .read(|reader| {
            reader.list_dead_letters(1, None)?;
            reader.dead_letter_count()
        })
        .await;
    let (status, detail) = count.map_or_else(
        |_| {
            (
                PreflightStatus::Fail,
                json!({
                    "shard_id": shard_id,
                    "status": "fail",
                    "error": "dead-letter table is not readable",
                }),
            )
        },
        |count| {
            (
                PreflightStatus::Pass,
                json!({ "shard_id": shard_id, "status": "pass", "dead_letter_count": count }),
            )
        },
    );
    let passed = status == PreflightStatus::Pass;
    check(
        "dlq_read_access",
        status,
        if passed {
            "dead-letter queue read access is available on every configured shard"
        } else {
            "dead-letter queue read access failed on one or more shards"
        },
        (!passed).then_some("Open the file with this plugin version, and check its permissions."),
        if passed { Vec::new() } else { vec![shard_id] },
        json!({ "shards": [detail] }),
    )
}

/// A live process serves each registered queue.
///
/// Each process writes the queues that it serves to its worker row: the
/// driver of the file, and each sibling that serves the task market. So
/// the check reads the healthy rows that are not stopped, as a Postgres
/// preflight reads the worker rows. A local driver adds its own queues,
/// because its row can lag its boot. A local driver with no task market
/// and no queue list serves each queue. A queue that no live process
/// serves is uncovered. With no registry, the check falls back to the
/// driver of the file, which claims each task of the file.
async fn worker_coverage(
    state: &ApiState,
    handle: &HarvestSqlite,
    shard: i32,
) -> PreflightCheckResult {
    let declared: Vec<String> = queues(handle).into_iter().map(str::to_owned).collect();
    let uncovered = match state.workers.get() {
        Some(workers) => {
            let threshold = state.flags.worker_stale_threshold();
            let own = if handle.is_front() {
                Some(&[][..])
            } else {
                workers.own()
            };
            match own.map(|own| workers.unserved_queues(&declared, own, threshold)) {
                None => Vec::new(),
                Some(unserved) => match unserved.await {
                    Ok(uncovered) => uncovered,
                    Err(error) => {
                        return check(
                            "worker_coverage",
                            PreflightStatus::Fail,
                            "the worker registry cannot be read, so no queue has a known worker",
                            Some("Check the control database of this volume."),
                            vec![shard],
                            json!({ "queues": declared, "uncovered": declared, "error": error }),
                        );
                    }
                },
            }
        }
        None if handle.is_front() => declared.clone(),
        None => Vec::new(),
    };
    if uncovered.is_empty() {
        return check(
            "worker_coverage",
            PreflightStatus::Pass,
            "active fresh worker coverage exists for every referenced queue and shard",
            None,
            Vec::new(),
            json!({ "queues": declared, "uncovered": [] }),
        );
    }
    check(
        "worker_coverage",
        PreflightStatus::Fail,
        "at least one referenced queue has no healthy active worker coverage",
        Some(
            "Start at least one healthy active worker for every referenced queue on each \
             affected shard.",
        ),
        vec![shard],
        json!({ "queues": declared, "uncovered": uncovered }),
    )
}

#[cfg(test)]
mod tests;
