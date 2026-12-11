//! Query parameters, form bodies and shared row types of the dashboard pages.

use super::common::url_encode;
use autumn_harvest::models::DeadLetter;
use autumn_harvest::models::ExternalTask;
use autumn_harvest::models::HarvestEvent;
use autumn_harvest::models::HarvestSignal;
use autumn_harvest::models::HarvestTimer;
use autumn_harvest::models::TaskQueueItem;
use autumn_harvest::types::ShardId;
use autumn_harvest::workers::WorkerHealth;
use autumn_harvest::workers::WorkerRow;
use autumn_web::error::AutumnError;
use jiff::Timestamp;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct WorkflowListParams {
    #[serde(default)]
    pub(super) page: Option<String>,
    #[serde(default)]
    pub(super) limit: Option<String>,
    #[serde(default)]
    pub(super) state: Option<String>,
    #[serde(default)]
    pub(super) workflow_name: Option<String>,
    #[serde(default)]
    pub(super) search_attr_key: Option<String>,
    #[serde(default)]
    pub(super) search_attr_value: Option<String>,
    /// ISO 8601 / RFC 3339 lower bound on `started_at`.
    #[serde(default)]
    pub(super) started_after: Option<String>,
    /// ISO 8601 / RFC 3339 upper bound on `started_at`.
    #[serde(default)]
    pub(super) started_before: Option<String>,
    /// Free-text prefix/substring match on execution id (UUID string).
    #[serde(default)]
    pub(super) exec_id_search: Option<String>,
    /// A `filter` expression (issue #1982).
    #[serde(default)]
    pub(super) filter: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct WorkflowDetailParams {
    // `event_page`/`jump_event` are `String`, not `i64`. This is the same
    // fix as `page`/`limit` on the Workflows, Workers, DLQ and Schedules
    // pages (#1540/#1560/#1588/#1619), and as `node`/`refresh` on the DAG
    // detail page. An `i64`-typed field fails axum's query deserialization
    // on non-numeric text with a bare 400 before this handler -- or the
    // `log_level` filter -- ever runs. Unlike a list page, that also
    // discards the whole execution view: status, blocked-on panel, activity
    // attempts, signals panel and the event timeline (issue #1627).
    /// Zero-based page index for the event timeline.
    #[serde(default)]
    pub(super) event_page: Option<String>,
    /// Flash message to display at the top of the detail page.
    #[serde(default)]
    pub(super) flash: Option<String>,
    /// Jump to the page containing this 1-based event number.
    #[serde(default)]
    pub(super) jump_event: Option<String>,
    /// Level filter for the durable workflow-logs panel (issue #790):
    /// `info` | `warn` | `error`. Absent or unrecognised means "all levels".
    #[serde(default)]
    pub(super) log_level: Option<String>,
}

/// Entered values and the validation error for the Send signal / Reset to
/// event N / Trigger update forms. Passed in memory from a failed POST
/// handler to [`render_workflow_detail_page`] (issue #1687).
///
/// Each of the three action forms on the workflow detail page is a
/// `<details>`-collapsed form that POSTs back to this same page. Before
/// this type existed, every failure branch of those handlers redirected to
/// `?flash={error}` alone. The redirect re-rendered the form collapsed and
/// empty. The operator's signal name, JSON payload, reset event
/// number/reason, or update name/payload were gone. Only a generic
/// top-of-page flash said something had failed.
///
/// A rejected submission never becomes a redirect at all now. See
/// [`render_workflow_detail_page`]'s own doc comment for why a payload in
/// the URL is itself a problem, not just a lost-data one. Instead the POST
/// handler renders this page directly. It passes the rejected values here.
/// `render_workflow_detail` uses them to keep the relevant `<details>`
/// open, and to pre-fill the inputs with what was submitted. It shows the
/// error inline next to the field that caused it.
#[derive(Debug, Default)]
pub(super) struct WorkflowActionEcho {
    pub(super) signal_error: Option<String>,
    pub(super) signal_name: Option<String>,
    pub(super) signal_payload: Option<String>,
    pub(super) reset_error: Option<String>,
    pub(super) reset_event: Option<String>,
    pub(super) reset_reason: Option<String>,
    pub(super) update_error: Option<String>,
    pub(super) update_name: Option<String>,
    pub(super) update_payload: Option<String>,
    /// The error of a refused agent answer (issue #2972).
    pub(super) answer_error: Option<String>,
    pub(super) answer_signal_name: Option<String>,
    pub(super) answer_payload: Option<String>,
    pub(super) answer_key: Option<String>,
    /// The `<base href>` of a page that renders at an action URL. `None`
    /// means `..`, the base of `/workflows/{id}/<action>`. The answer route
    /// is one segment deeper, so it sets `../..`.
    pub(super) action_base: Option<&'static str>,
}

// ---------------------------------------------------------------------------
// Workflow detail action form structs
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub(super) struct WorkflowCancelForm {
    #[serde(default)]
    pub(super) reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WorkflowPauseForm {
    #[serde(default)]
    pub(super) reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WorkflowTerminateForm {
    #[serde(default)]
    pub(super) reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WorkflowSignalForm {
    pub(super) signal_name: String,
    #[serde(default)]
    pub(super) payload: Option<String>,
}

/// The Vantage answer form of an agent wait (issue #2972).
#[derive(Debug, Deserialize)]
pub(super) struct WorkflowAnswerForm {
    /// The signal name of the wait, such as `tool_approval:0:0:c1`.
    pub(super) signal_name: String,
    /// The answer as JSON text.
    #[serde(default)]
    pub(super) payload: Option<String>,
    /// An optional caller key. The route stores it under `agent_answer:`.
    #[serde(default)]
    pub(super) idempotency_key: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WorkflowResetForm {
    /// Raw submitted text, not `i64`. A malformed value must reach the
    /// handler as text. It then redisplays as a flash error, instead of
    /// aborting the request at the `Form` extractor. See
    /// `parse_reset_to_event_id`.
    #[serde(default)]
    pub(super) reset_to_event_id: String,
    #[serde(default)]
    pub(super) reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WorkflowTriggerUpdateForm {
    pub(super) update_name: String,
    #[serde(default)]
    pub(super) payload: Option<String>,
}

// ---------------------------------------------------------------------------
// Blocked-on panel data
// ---------------------------------------------------------------------------

pub(super) struct BlockedOnData {
    pub(super) activities: Vec<TaskQueueItem>,
    pub(super) external_tasks: Vec<ExternalTask>,
    pub(super) timers: Vec<HarvestTimer>,
    pub(super) signals: Vec<HarvestSignal>,
    /// The replay-derived open-awaitables report (issue #615).
    ///
    /// It is the SAME report `GET /workflows/{id}/awaitables` serves (built by
    /// `crate::api::build_awaitables_report`). So the UI panel and the API can
    /// never disagree about what the run is parked on. Unlike the side-table
    /// lists above it also names awaited-but-UNSENT signals, pending child
    /// workflows, and `await_condition` parks. `None` for terminal executions
    /// or when the report could not be built (best-effort — the page still
    /// renders the side-table inventory).
    pub(super) awaitables: Option<crate::api::WorkflowAwaitablesResponse>,
    /// Default response-side byte cap applied to a pending activity's heartbeat
    /// checkpoint payload before rendering (global #252 activity-result cap,
    /// #503). `0` = uncapped. Used when no per-activity override applies.
    pub(super) heartbeat_details_cap: u64,
    /// Per-activity effective heartbeat checkpoint cap, keyed by activity name
    /// (per-activity `max_result_bytes` raised against the global ceiling).
    /// It matches the API stack handler, so configured large-payload activities
    /// keep full checkpoint visibility (#503). Missing names fall back to
    /// `heartbeat_details_cap`.
    pub(super) heartbeat_caps: std::collections::HashMap<String, u64>,
}

#[derive(Debug, Deserialize)]
pub struct WorkerListParams {
    // `page`/`limit` are `String`, not `i64`. See `list_workers_ui`'s
    // handling for why: an `i64`-typed field fails axum's query
    // deserialization on non-numeric text with a bare 400 before this
    // handler ever runs. That discards every other filter already on the
    // URL.
    #[serde(default)]
    pub(super) page: Option<String>,
    #[serde(default)]
    pub(super) limit: Option<String>,
    /// Filter by lifecycle status: `Active`, `Draining`, or `Stopped`.
    #[serde(default)]
    pub(super) status: Option<String>,
    /// Filter by source shard id.
    #[serde(default)]
    pub(super) shard: Option<String>,
    /// Set to `"true"` to show only stale workers.
    #[serde(default)]
    pub(super) stale: Option<String>,
    /// Filter by build ID (exact match).
    #[serde(default)]
    pub(super) build_id: Option<String>,
    /// Auto-refresh interval in seconds (emits a `<meta http-equiv="refresh">`
    /// tag). `String`, not `u64` — same fix as `page`/`limit` above (issue
    /// #1604), reusing `parse_refresh_query_field` (issue #1630).
    #[serde(default)]
    pub(super) refresh: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct BuildRoutingListParams {
    /// Flash message forwarded after a form action redirect.
    #[serde(default)]
    pub(super) flash: Option<String>,
    /// When set, filter tables to entries related to this build ID.
    #[serde(default)]
    pub(super) build_id: Option<String>,
    // The six `set_policy_*`/`compat_*` fields below carry a rejected
    // submission's entered values and error text back through the redirect.
    // Issue #1687 fixed this data-loss gap on the workflow detail page.
    // This applies the same fix to the sibling forms it did not touch.
    // Before this, a validation failure or a partial-shard failure
    // re-rendered both forms empty. That discarded every field the operator
    // had already typed, behind one generic top-of-page flash.
    /// Error text for the "Set Build Policy" form, if its last submission failed.
    #[serde(default)]
    set_policy_error: Option<String>,
    #[serde(default)]
    set_policy_queue_name: Option<String>,
    #[serde(default)]
    set_policy_build_id: Option<String>,
    #[serde(default)]
    set_policy_deployment_name: Option<String>,
    /// The operation id of a failed "Set Build Policy" submission, so a
    /// retry reuses its ramp id (issue #1814).
    #[serde(default)]
    set_policy_operation_id: Option<String>,
    /// Error text for the "Declare Compatibility" form, if its last submission failed.
    #[serde(default)]
    compat_error: Option<String>,
    #[serde(default)]
    compat_build_id: Option<String>,
    #[serde(default)]
    compat_compatible_with: Option<String>,
}

/// Entered values and error text echoed back into the build-routing action
/// forms after a rejected submission. `None` on a field means render it
/// empty, matching a fresh page load — see `BuildRoutingListParams` above.
#[derive(Debug, Default)]
pub(super) struct BuildRoutingActionEcho {
    pub(super) set_policy_error: Option<String>,
    pub(super) set_policy_queue_name: Option<String>,
    pub(super) set_policy_build_id: Option<String>,
    pub(super) set_policy_deployment_name: Option<String>,
    pub(super) set_policy_operation_id: Option<String>,
    pub(super) compat_error: Option<String>,
    pub(super) compat_build_id: Option<String>,
    pub(super) compat_compatible_with: Option<String>,
}

impl From<&BuildRoutingListParams> for BuildRoutingActionEcho {
    fn from(params: &BuildRoutingListParams) -> Self {
        Self {
            set_policy_error: params.set_policy_error.clone(),
            set_policy_queue_name: params.set_policy_queue_name.clone(),
            set_policy_build_id: params.set_policy_build_id.clone(),
            set_policy_deployment_name: params.set_policy_deployment_name.clone(),
            set_policy_operation_id: params.set_policy_operation_id.clone(),
            compat_error: params.compat_error.clone(),
            compat_build_id: params.compat_build_id.clone(),
            compat_compatible_with: params.compat_compatible_with.clone(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct BuildRoutingSetPolicyForm {
    pub(super) queue_name: String,
    pub(super) build_id: String,
    #[serde(default)]
    pub(super) deployment_name: Option<String>,
    /// The operation id that the form carries (issue #1814).
    #[serde(default)]
    pub(super) operation_id: Option<String>,
}

/// The operation id of one "Set Build Policy" submission (issue #1814).
///
/// The form carries the id in a hidden field. A failed submission echoes it
/// back, so a retry of the same form reuses it. The handler passes it to
/// every shard as the caller ramp id, so a partial fan-out and its retry
/// give a retained ramp one identity. A missing or malformed id gets a new
/// one.
pub(super) fn set_policy_operation_id(raw: Option<&str>) -> uuid::Uuid {
    raw.and_then(|id| uuid::Uuid::parse_str(id.trim()).ok())
        .unwrap_or_else(uuid::Uuid::new_v4)
}

/// The caller `ramp_id` of one "Set Build Policy" submission (issue #1814).
///
/// It derives from the operation id and the request. A retry of the same
/// form gets the same id. A changed request under the same operation id
/// gets a new id, so every shard rewrites the ramp under that new id.
pub(super) fn set_policy_ramp_id(
    operation_id: uuid::Uuid,
    queue_name: &str,
    build_id: &str,
    deployment_name: Option<&str>,
) -> uuid::Uuid {
    let operation = operation_id.to_string();
    crate::api::derived_ramp_id(&[
        Some("ui-policy"),
        Some(operation.as_str()),
        Some(queue_name),
        Some(build_id),
        deployment_name,
    ])
}

/// The redirect after a failed "Set Build Policy" submission. It echoes the
/// entered values, the error and the operation id back into the form.
pub(super) fn set_policy_failure_redirect(
    error: &str,
    queue_name: &str,
    build_id: &str,
    deployment_name: &str,
    operation_id: uuid::Uuid,
) -> String {
    format!(
        "../build-routing?set_policy_error={}&set_policy_queue_name={}&set_policy_build_id={}&set_policy_deployment_name={}&set_policy_operation_id={operation_id}",
        url_encode(error),
        url_encode(queue_name),
        url_encode(build_id),
        url_encode(deployment_name),
    )
}

#[derive(Debug, Deserialize)]
pub(super) struct BuildRoutingCompatForm {
    pub(super) build_id: String,
    pub(super) compatible_with: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct BuildRoutingRetireForm {
    pub(super) build_id: String,
}

#[derive(Debug, Deserialize)]
pub struct DeadLetterListParams {
    // `page`/`limit` are `String`, not `i64` — same fix as
    // `WorkerListParams` and `WorkflowListParams` (#1540/#1560). An
    // `i64`-typed field fails axum's query deserialization on non-numeric
    // text with a bare 400 before this handler ever runs. That discards
    // every other filter already on the URL.
    #[serde(default)]
    pub(super) page: Option<String>,
    #[serde(default)]
    pub(super) limit: Option<String>,
    #[serde(default)]
    pub(super) workflow_name: Option<String>,
    #[serde(default)]
    pub(super) task_kind: Option<String>,
    #[serde(default)]
    pub(super) failed_after: Option<String>,
    #[serde(default)]
    pub(super) failed_before: Option<String>,
    #[serde(default)]
    pub(super) shard_id: Option<String>,
    // `refresh` is `String`, not `u64` — same fix as `page`/`limit` above
    // (issue #1604), reusing `parse_refresh_query_field` (issue #1630).
    #[serde(default)]
    pub(super) refresh: Option<String>,
    #[serde(default)]
    pub(super) flash: Option<String>,
    /// `summary` switches to the root-cause aggregation view (issue #385).
    #[serde(default)]
    pub(super) view: Option<String>,
    /// Comma-separated grouping dimensions for the summary view.
    #[serde(default)]
    pub(super) group_by: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeadLetterTaskKind {
    Activity,
    Workflow,
}

impl DeadLetterTaskKind {
    pub(super) fn parse(raw: &str) -> Result<Self, AutumnError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "activity" => Ok(Self::Activity),
            "workflow" => Ok(Self::Workflow),
            other => Err(AutumnError::bad_request_msg(format!(
                "unknown task_kind '{other}'; expected Activity or Workflow"
            ))),
        }
    }

    pub(super) const fn as_db_value(self) -> &'static str {
        match self {
            Self::Activity => "ACTIVITY",
            Self::Workflow => "WORKFLOW",
        }
    }

    pub(super) const fn as_label(self) -> &'static str {
        match self {
            Self::Activity => "Activity",
            Self::Workflow => "Workflow",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct DeadLetterUiFilters {
    pub(super) workflow_name: Option<String>,
    pub(super) task_kind: Option<DeadLetterTaskKind>,
    pub(super) failed_after: Option<Timestamp>,
    pub(super) failed_before: Option<Timestamp>,
    pub(super) shard_id: Option<i32>,
}

impl DeadLetterUiFilters {
    pub(super) const fn is_empty(&self) -> bool {
        self.workflow_name.is_none()
            && self.task_kind.is_none()
            && self.failed_after.is_none()
            && self.failed_before.is_none()
            && self.shard_id.is_none()
    }
}

#[derive(Debug, Clone)]
pub(super) struct DeadLetterUiRow {
    pub(super) shard_id: ShardId,
    pub(super) dead_letter: DeadLetter,
    pub(super) workflow_name: Option<String>,
    pub(super) events: Vec<HarvestEvent>,
}

// ---------------------------------------------------------------------------
// Per-shard query result (Ok = rows, Err = error message)
// ---------------------------------------------------------------------------

pub(super) type ShardWorkerResult = (ShardId, Result<Vec<WorkerRow>, String>);

pub(super) type ShardDeadLetterResult = (ShardId, Result<Vec<DeadLetterUiRow>, String>);

// ---------------------------------------------------------------------------
// Internal fleet stats computed from the full unfiltered worker list
// ---------------------------------------------------------------------------

pub(super) struct WorkerFleetStats {
    pub(super) total: usize,
    pub(super) active: usize,
    pub(super) draining: usize,
    pub(super) stopped: usize,
    pub(super) stale: usize,
    pub(super) any_shard_errored: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BannerState {
    Healthy,
    Degraded,
    Unhealthy,
}

impl BannerState {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "Healthy",
            Self::Degraded => "Degraded",
            Self::Unhealthy => "Unhealthy",
        }
    }
}

pub(super) fn compute_fleet_stats(shard_results: &[ShardWorkerResult]) -> WorkerFleetStats {
    let any_shard_errored = shard_results.iter().any(|(_, r)| r.is_err());
    let mut total = 0usize;
    let mut active = 0usize;
    let mut draining = 0usize;
    let mut stopped = 0usize;
    let mut stale = 0usize;

    for (_, result) in shard_results {
        if let Ok(rows) = result {
            for row in rows {
                total += 1;
                match row.worker.status.as_str() {
                    "Active" => active += 1,
                    "Draining" => draining += 1,
                    _ => stopped += 1,
                }
                if row.health == WorkerHealth::Stale {
                    stale += 1;
                }
            }
        }
    }

    WorkerFleetStats {
        total,
        active,
        draining,
        stopped,
        stale,
        any_shard_errored,
    }
}

pub(super) const fn determine_banner_state(stats: &WorkerFleetStats) -> Option<BannerState> {
    if stats.total == 0 && !stats.any_shard_errored {
        return None;
    }
    // Shard errors mean partial visibility. Active workers can exist on the
    // unreachable shard, so cap severity at Degraded.
    if stats.any_shard_errored {
        return Some(BannerState::Degraded);
    }
    if stats.active == 0 {
        return Some(BannerState::Unhealthy);
    }
    if stats.stale > 0 {
        return Some(BannerState::Degraded);
    }
    Some(BannerState::Healthy)
}

// Numeric sort key for a worker: (status_rank, is_healthy, worker_id).
// Stale workers sort before healthy within the same status bucket.
pub(super) fn worker_sort_key(row: &WorkerRow) -> (u8, u8, &str) {
    let status_rank = match row.worker.status.as_str() {
        "Active" => 0,
        "Draining" => 1,
        _ => 2,
    };
    let health_rank = u8::from(row.health != WorkerHealth::Stale);
    (status_rank, health_rank, row.worker.worker_id.as_str())
}
