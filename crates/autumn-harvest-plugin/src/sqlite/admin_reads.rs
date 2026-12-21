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
//! The file is one shard, so each fan-out body names shard `0`. The pure
//! steps of the Postgres routes build each body, so the two backends cannot
//! drift on a field.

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

use super::HarvestSqlite;
use super::api::ApiState;
use crate::api::{EffectiveConfigResponse, HarvestApiState};
use crate::overrides_api::{
    OverridesView, ScheduleOverrideEntry, activity_default_entries, run_default_entries,
};
use crate::preflight::{PreflightCheckResult, PreflightReport, PreflightStatus, check};
use crate::shard_fanout::ShardObservation;
use crate::usage::{UsageParams, UsageResponse, build_usage_response};

/// The one shard of a Harvest file.
const SHARD: i32 = 0;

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
/// reads: it never rewrites a row and never moves the sweep. A failed read
/// reports the shard as unavailable, never as zero rows remaining.
async fn codec_rotation(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    let codecs = state.flags.payload_codecs();
    let active_key_id = codecs.active_key_id();
    let registered_key_ids = codecs.registered_key_ids();
    let pinned = active_key_id.clone();
    let read = handle
        .read(move |reader| reader.codec_rotation_progress_against(&codecs, &pinned))
        .await;
    let observation = match read {
        Ok(progress) => ShardObservation {
            shard_id: SHARD,
            rows: vec![(SHARD, progress)],
            error: None,
        },
        Err(error) => ShardObservation {
            shard_id: SHARD,
            rows: Vec::new(),
            error: Some(error.to_string()),
        },
    };
    Ok(Json(crate::api::codec_rotation_report(
        &active_key_id,
        &registered_key_ids,
        vec![observation],
    )))
}

/// The configuration view of a plugin that drives its file every `tick`.
///
/// The file is one shard that one writer serves. So the topology names
/// shard `0`, and the pool has one connection.
pub(super) fn capture_config(
    worker: &WorkerConfig,
    caps: PayloadCapsView,
    tick: Duration,
) -> EffectiveConfigView {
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
            configured: false,
            shard_count: 0,
            shard_ids: vec![SHARD],
        }),
        None,
    )
}

/// `GET /admin/config`, as on Postgres.
///
/// The `tls.stored` policy is the row of the control file. A failed read
/// gives `null`, as on Postgres. A failed override read counts shard `0`
/// in `unavailable_shards`.
async fn config(
    State(state): State<ApiState>,
) -> Result<Json<EffectiveConfigResponse>, AutumnError> {
    let handle = state.handle()?;
    let view = handle.catalog().effective_config.clone().ok_or_else(|| {
        AutumnError::service_unavailable_msg("effective configuration not available")
    })?;
    let overrides = Some(collect_overrides(&state, &handle).await.counts());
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
/// A failed read names shard `0` in `unavailable_shards`. It never reads
/// as an empty list.
async fn overrides(State(state): State<ApiState>) -> Result<Json<OverridesView>, AutumnError> {
    let handle = state.handle()?;
    Ok(Json(collect_overrides(&state, &handle).await))
}

/// Every stored override of the file of `handle` and of the control file.
///
/// The schedule overrides live in the file of the request. The run-default
/// and activity default overrides live in the control file. A failed read
/// of any of them names shard `0` as unavailable, and the list keeps the
/// rest, as on Postgres.
async fn collect_overrides(state: &ApiState, handle: &HarvestSqlite) -> OverridesView {
    let mut view = OverridesView {
        schedule_overrides: Vec::new(),
        run_default_overrides: Vec::new(),
        activity_default_overrides: Vec::new(),
        unavailable_shards: Vec::new(),
    };
    match handle
        .read(autumn_harvest_sqlite::SqliteReader::schedule_overrides)
        .await
    {
        Ok(rows) => {
            view.schedule_overrides = rows
                .into_iter()
                .map(|row| ScheduleOverrideEntry {
                    shard_ids: vec![SHARD],
                    summary: override_summary(row),
                })
                .collect();
            // Postgres lists by kind, then name.
            view.schedule_overrides.sort_by(|a, b| {
                (&a.summary.kind, &a.summary.name).cmp(&(&b.summary.kind, &b.summary.name))
            });
        }
        Err(error) => view.name_unavailable(SHARD, error.to_string()),
    }
    match super::type_defaults::stored_overrides(state).await {
        Ok(rows) => view.run_default_overrides = run_default_entries(rows),
        Err(error) => view.name_unavailable(SHARD, error.to_string()),
    }
    match super::type_defaults::stored_activity_overrides(state).await {
        Ok(rows) => view.activity_default_overrides = activity_default_entries(rows),
        Err(error) => view.name_unavailable(SHARD, error.to_string()),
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
    let observation = match handle.read(move |reader| reader.usage(&query)).await {
        Ok(rows) => ShardObservation {
            shard_id: SHARD,
            rows: rows.into_iter().map(usage_shard_row).collect(),
            error: None,
        },
        Err(error) => ShardObservation {
            shard_id: SHARD,
            rows: Vec::new(),
            error: Some(error.to_string()),
        },
    };
    let response = build_usage_response(
        params.from,
        params.to,
        &params.group_by,
        vec![observation],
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
/// The checks that read the file run under the Postgres budget. A check
/// past it fails the report. The dead-letter check is one of them, as on
/// Postgres. The auth and scanner checks always run, so a
/// wedged file cannot hide them.
async fn preflight(State(state): State<ApiState>) -> Result<Json<PreflightReport>, AutumnError> {
    let handle = state.handle()?;
    let api_reachability = api_reachability(&handle);
    let admin_auth_boundary = crate::preflight::check_admin_auth_boundary(&state.flags);
    let file_checks = tokio::time::timeout(crate::preflight::DB_CHECK_BUDGET, async {
        (
            migrations(&handle).await,
            driver_checks(&handle).await,
            dlq_read_access(&handle).await,
        )
    })
    .await;
    let mut checks = vec![api_reachability];
    let mut dlq = None;
    match file_checks {
        Ok((migrations, (shards, writer_lock), dead_letters)) => {
            checks.push(migrations);
            checks.push(shards);
            checks.push(writer_lock);
            dlq = Some(dead_letters);
        }
        Err(_) => checks.push(check(
            "file_checks",
            PreflightStatus::Fail,
            "the checks that read the Harvest file did not finish in the budget",
            Some("Check the disk of the Harvest file and the driver task of the plugin."),
            Vec::new(),
            json!({ "budget_secs": crate::preflight::DB_CHECK_BUDGET.as_secs() }),
        )),
    }
    checks.push(worker_coverage(&handle));
    checks.extend(dlq);
    checks.push(admin_auth_boundary);
    checks.push(crate::preflight::check_scanner_liveness());
    Ok(Json(crate::preflight::report_of(checks)))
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
async fn migrations(handle: &HarvestSqlite) -> PreflightCheckResult {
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
            vec![SHARD],
            json!({ "missing_tables": missing }),
        ),
        Err(error) => check(
            "migrations",
            PreflightStatus::Fail,
            "the schema of the Harvest file could not be read",
            Some("Check the path and the permissions of the Harvest file."),
            vec![SHARD],
            json!({ "error": error.to_string() }),
        ),
    }
}

/// The file reads, and its driver writes and holds the writer lock.
///
/// The driver opens the file with the writer lock, and holds it while it
/// runs. So a job that the driver runs proves both.
async fn driver_checks(handle: &HarvestSqlite) -> (PreflightCheckResult, PreflightCheckResult) {
    let readable = handle
        .read(|reader| reader.missing_schema_tables().map(drop))
        .await;
    let writable = handle.run(|_runtime| ()).await;
    let read_error = readable.as_ref().err().map(ToString::to_string);
    let write_error = writable.as_ref().err().map(ToString::to_string);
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
        (!passed).then_some("Check the path, the disk and the permissions of the Harvest file."),
        if passed { Vec::new() } else { vec![SHARD] },
        json!({ "shards": [{
            "shard_id": SHARD,
            "status": if passed { "pass" } else { "fail" },
            "readable": read_error.is_none(),
            "writable": write_error.is_none(),
            "error": read_error.as_ref().or(write_error.as_ref()),
        }] }),
    );
    let writer_lock = write_error.map_or_else(
        || {
            check(
                "writer_lock",
                PreflightStatus::Pass,
                "the driver of this process holds the writer lock of the Harvest file",
                None,
                Vec::new(),
                json!({ "held": true }),
            )
        },
        |error| {
            check(
                "writer_lock",
                PreflightStatus::Fail,
                "the driver of the Harvest file does not answer",
                Some("Restart the app. One process may hold the writer lock of a file."),
                vec![SHARD],
                json!({ "held": false, "error": error }),
            )
        },
    );
    (shards, writer_lock)
}

/// The dead-letter table of the file reads, as on Postgres.
///
/// The probe reads one row of the table, then counts the rows. The detail
/// of the one shard holds the count, or the error of the failed read.
async fn dlq_read_access(handle: &HarvestSqlite) -> PreflightCheckResult {
    let count = handle
        .read(|reader| {
            reader.list_dead_letters(1, None)?;
            reader.dead_letter_count()
        })
        .await;
    let (status, shard) = count.map_or_else(
        |_| {
            (
                PreflightStatus::Fail,
                json!({
                    "shard_id": SHARD,
                    "status": "fail",
                    "error": "dead-letter table is not readable",
                }),
            )
        },
        |count| {
            (
                PreflightStatus::Pass,
                json!({ "shard_id": SHARD, "status": "pass", "dead_letter_count": count }),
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
        if passed { Vec::new() } else { vec![SHARD] },
        json!({ "shards": [shard] }),
    )
}

/// The driver runs each registered queue.
///
/// The driver of the file is the one worker. It claims every task of the
/// file, so no queue lacks a worker.
fn worker_coverage(handle: &HarvestSqlite) -> PreflightCheckResult {
    check(
        "worker_coverage",
        PreflightStatus::Pass,
        "the driver of the Harvest file runs every registered queue",
        None,
        Vec::new(),
        json!({ "queues": queues(handle), "uncovered": [] }),
    )
}
