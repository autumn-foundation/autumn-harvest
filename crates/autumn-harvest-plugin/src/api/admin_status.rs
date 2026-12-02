//! Admin status, effective config, canary and version usage routes.

use super::errors::map_error;
use super::list_query::observe_shards;
use super::state::HarvestApiState;
use super::workflow_bodies::ShardHealthQuery;
use crate::preflight::{PreflightReport, build_preflight_report};
use crate::shard_fanout;
use crate::shard_health::{ShardHealthReport, build_shard_health_report};
use crate::version_gate_retirement::{RetirementCheckQuery, build_retirement_check_report};
use crate::version_usage::{VersionUsageQuery, build_version_usage_report};
use crate::workflow_reachability::{WorkflowReachabilityQuery, build_workflow_reachability_report};
use autumn_harvest::error::HarvestError;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Query;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::Serialize;
use serde_json::Value;

// Issue #1609: this handler used to reset the deployment profile from
// `AppState::profile()` on every call.
//
// The reset was redundant on the `HarvestPlugin` path. `plugin.rs`'s
// `start_harvest_runtime` sets the profile once at startup, before this
// handler can run.
//
// The reset was harmful on a standalone mount. The admin gate
// (`require_admin`, a `route_layer`) reads the profile before this handler
// runs. The reset here can never open the gate for its own request.
//
// The reset could also close a gate an embedder had opened. Some mounts use
// a placeholder `AppState`, for example `AppState::for_test()`. Its
// `profile()` method returns `"default"`. A first request could pass
// through a profile the embedder set with
// `HarvestApiState::set_deployment_profile`. The handler would then
// overwrite that profile with `"default"` as a side effect of the response.
// Every later request would then fail the gate.
//
// A preflight check reports the current profile. It must not also change
// the profile.
//
// Issue #1606: that reset was also the only reader of the router's
// `autumn_web::AppState`. Removing it is what lets both routers be
// `Router<()>`, so an embedder no longer constructs an `AppState` it has no
// other use for.
pub(super) async fn preflight(
    Extension(api_state): Extension<HarvestApiState>,
) -> Json<PreflightReport> {
    Json(build_preflight_report(&api_state).await)
}

pub(super) async fn shards_health(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<ShardHealthQuery>,
) -> Json<ShardHealthReport> {
    Json(build_shard_health_report(&api_state, query.candidate_shard).await)
}

/// `GET /admin/queue-coverage` — report task queues with pending work but
/// zero live workers polling them (issue #774).
///
/// Read-only, admin-gated, and infallible with respect to shard reachability.
/// It fans out across every readable shard. A per-shard failure becomes that
/// shard's inspection error and does not fail the request. The module docs of
/// [`crate::queue_coverage`] give the coverage definition and the paused-queue
/// exclusion. They also tell it from build-id reachability (#171) and shard
/// health (#522).
///
/// The one thing this endpoint *does* reject outright is a malformed query
/// string. [`crate::strict_query::parse_raw_query_pairs_strict`] parses the
/// raw query, not the `Query<Vec<(String, String)>>` extractor of axum. So an
/// invalid percent-encoded byte sequence (e.g. `?queue_name=%FF`) returns the
/// documented `400` JSON error. It does not silently become `U+FFFD` and give
/// a false-clean result for a scoped deploy gate (issue #774). Issue #1151
/// applied this to every other raw-pairs route.
pub(super) async fn queue_coverage(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> axum::response::Response {
    let pairs =
        match crate::strict_query::decode_or_queue_coverage_bad_request(raw_query.as_deref()) {
            Ok(pairs) => pairs,
            Err(response) => return response,
        };
    let query = crate::queue_coverage::QueueCoverageQuery::from_query_pairs(&pairs);
    Json(crate::queue_coverage::build_queue_coverage_report(&api_state, query).await)
        .into_response()
}

/// `GET /admin/status` — rolled-up management health summary (issue #679).
///
/// Composes five existing read models (workers, shards, dead-letters, queues,
/// stalled workflows) into one JSON document with a single worst-of verdict.
/// Read-only and admin-gated; never fails wholesale on an unreachable shard.
pub(super) async fn admin_status(
    Extension(api_state): Extension<HarvestApiState>,
) -> Json<crate::status_summary::HealthSummaryReport> {
    let thresholds = api_state.status_thresholds();
    Json(crate::status_summary::build_status_report(&api_state, &thresholds).await)
}

/// `GET /admin/config` — return the resolved effective runtime configuration,
/// secret-free (issue #695).
///
/// Read-only, admin-gated. Serves the [`EffectiveConfigView`] carried by the
/// installed runtime. Secret-bearing configuration (notification URLs, sharded
/// pool handle) appears only as presence booleans or counts, never a value. So
/// a connection string never appears in the response.
///
/// The snapshot lives *on* the [`HarvestApiRuntime`]. The shared
/// `HarvestRunner::start` bring-up seam of every deployment attaches it. An
/// un-started runtime fails closed with the standard "runtime not started"
/// error. A runtime from [`HarvestApiRuntime::new`] without
/// [`HarvestApiRuntime::with_effective_config`] has no snapshot. It *also*
/// fails closed. For an incident-triage endpoint, a plausible but wrong config
/// is worse than an honest error.
///
/// The body also carries `overrides`, the count of the stored operator
/// overrides (issue #2388). It is `null` when the runtime has no storage pool.
///
/// [`EffectiveConfigView`]: autumn_harvest::effective_config::EffectiveConfigView
pub(super) async fn effective_config(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<EffectiveConfigResponse>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let view = runtime.effective_config().ok_or_else(|| {
        map_error(HarvestError::Config(
            "effective configuration not available".to_string(),
        ))
    })?;
    let overrides = crate::overrides_api::collect_overrides(&api_state)
        .await
        .ok()
        .map(|overrides| overrides.counts());
    Ok(Json(EffectiveConfigResponse { view, overrides }))
}

/// The body of `GET /admin/config`.
#[derive(Serialize)]
pub(super) struct EffectiveConfigResponse {
    #[serde(flatten)]
    view: autumn_harvest::effective_config::EffectiveConfigView,
    overrides: Option<crate::overrides_api::OverrideCounts>,
}

/// `GET /admin/canary` — synthetic liveness canary freshness report (issue #796).
///
/// Read-only and admin-gated. Reports, per `(queue, shard)`, the age of the
/// latest COMPLETED built-in probe run. An operator or a staleness alert can
/// then tell a live pipeline from a wedged one. A stale probe means that
/// workers on that queue and shard poll but never complete, the scheduler
/// tick stalled, or the shard is write-blocked. Fans out across
/// every writable shard. `unavailable_shards` names an unreachable shard, and
/// `status` drops to `partial`/`unavailable`. The call does not fail.
/// When the canary is disabled an empty `complete` report is returned.
///
/// **Distinct from the #512 replay canary** (`POST /admin/workflows/replay-canary`),
/// which validates *code changes* by replaying histories — this reports the
/// *running pipeline*'s liveness.
pub(super) async fn admin_canary(
    Extension(api_state): Extension<HarvestApiState>,
) -> Json<crate::canary::CanaryReport> {
    Json(crate::canary::build_canary_report_from_shards(&api_state).await)
}

/// `GET /admin/codec/rotation` — report payload-codec key rotation progress
/// per shard (issue #948, AC7).
///
/// Read-only and side-effect-free: it runs the per-key census and reads the
/// sweep's resume cursor; it never rewrites a row and never advances the sweep.
///
/// Fails **closed** on partial availability, like the retirement gate that
/// the operator decides with this screen. An unreadable shard appears in
/// `unavailable_shards` with `status: "partial"`. It is never omitted and
/// never counted as zero rows remaining.
///
/// The body carries operator-chosen key *identifiers* and row counts only —
/// no key material and no payload content.
pub(super) async fn codec_rotation_status(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Value>, AutumnError> {
    let codecs = api_state.payload_codecs();
    // Pin the active key ONCE, before the fan-out. Each shard is read on its
    // own connection. A key read per shard lets a concurrent `set_active_key`
    // straddle the report. Shards seen before the flip count their old-key
    // rows as converted. Shards seen after count the rows of the same key as
    // remaining. The body then shows whichever key won the race.
    // The dangerous reading is `rows_remaining_total: 0` beside the *new*
    // `active_key_id`. The runbook tells the operator that this means the
    // outgoing key is safe to retire.
    let active_key_id = codecs.active_key_id();
    let observations = observe_shards(&api_state, |shard_id, mut conn| {
        let codecs = codecs.clone();
        let active_key_id = active_key_id.clone();
        async move {
            ::autumn_harvest::codec_rotation::load_shard_rotation_progress_against(
                &mut conn,
                shard_id,
                &codecs,
                &active_key_id,
            )
            .await
            .map(|progress| vec![(shard_id, progress)])
            .map_err(|e| e.to_string())
        }
    })
    .await?;

    let collected = shard_fanout::collect_fanout_rows(observations);
    let mut rows_remaining_total: i64 = 0;
    let mut shards: Vec<Value> = Vec::with_capacity(collected.rows.len());
    for (shard_id, progress) in collected.rows {
        let remaining = progress.rows_remaining();
        rows_remaining_total = rows_remaining_total.saturating_add(remaining);
        shards.push(serde_json::json!({
            "shard_id": shard_id,
            "rows_by_key_id": progress.rows_by_key_id,
            "rows_remaining": remaining,
            "cursor": progress.cursor,
        }));
    }

    Ok(Json(serde_json::json!({
        "active_key_id": active_key_id,
        "registered_key_ids": codecs.registered_key_ids(),
        "shards": shards,
        // Only meaningful when `status == "complete"`: an unread shard's rows
        // are unknown, not zero, so a `partial` total is a floor, not a count.
        "rows_remaining_total": rows_remaining_total,
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}

pub(super) async fn version_usage(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<VersionUsageQuery>,
) -> axum::response::Response {
    match build_version_usage_report(&api_state, query).await {
        Ok(report) => Json(report).into_response(),
        Err(error) => error.into_response(),
    }
}

pub(super) async fn version_gate_retirement_check(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<RetirementCheckQuery>,
) -> axum::response::Response {
    match build_retirement_check_report(&api_state, query).await {
        Ok(report) => Json(report).into_response(),
        Err(error) => error.into_response(),
    }
}

/// `GET /admin/workflow-types/reachability` — report per-workflow-type handler
/// reachability so an operator can gate safe handler removal (issue #520).
///
/// Read-only and side-effect-free: counts non-terminal executions per workflow
/// type across all shards and joins against the in-memory handler registry.
pub(super) async fn workflow_types_reachability(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<WorkflowReachabilityQuery>,
) -> axum::response::Response {
    match build_workflow_reachability_report(&api_state, query).await {
        Ok(report) => Json(report).into_response(),
        Err(error) => error.into_response(),
    }
}
