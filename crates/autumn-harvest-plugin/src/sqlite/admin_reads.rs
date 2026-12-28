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

use super::HarvestSqlite;
use super::api::ApiState;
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
/// The checks that read the file run under the Postgres budget. A check
/// past it fails the report. The dead-letter check is one of them, as on
/// Postgres. The auth and scanner checks always run, so a
/// wedged file cannot hide them.
async fn preflight(State(state): State<ApiState>) -> Result<Json<PreflightReport>, AutumnError> {
    let handle = state.handle()?;
    // The checks read the file of the request, as the shard of that file.
    let shard = super::fanout::shard_of(&state, &handle);
    let api_reachability = api_reachability(&handle);
    let admin_auth_boundary = crate::preflight::check_admin_auth_boundary(&state.flags);
    let file_checks = tokio::time::timeout(crate::preflight::DB_CHECK_BUDGET, async {
        (
            migrations(&handle, shard).await,
            driver_checks(&state, &handle, shard).await,
            dlq_read_access(&handle, shard).await,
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
    checks.push(worker_coverage(&state, &handle, shard).await);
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
async fn driver_checks(
    state: &ApiState,
    handle: &HarvestSqlite,
    shard: i32,
) -> (PreflightCheckResult, PreflightCheckResult) {
    let readable = handle
        .read(|reader| reader.missing_schema_tables().map(drop))
        .await;
    let writer = writer_of(state, handle).await;
    let read_error = readable.as_ref().err().map(ToString::to_string);
    let write_error = writer.as_ref().err().cloned();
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
