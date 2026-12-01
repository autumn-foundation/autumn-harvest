//! Request and response bodies of the schedule routes.

use autumn_harvest::models::BackfillLogRow;
use autumn_harvest::policy::{Schedule, default_schedule_jitter};
use serde::{Deserialize, Serialize};

/// Kind tag on a schedule entry returned by `GET /admin/schedules`.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ScheduleKind {
    Dag,
    Workflow,
}

/// Summary of the most recent backfill for a schedule (surfaced in `GET /admin/schedules`).
#[derive(Debug, Serialize)]
pub(super) struct BackfillSummary {
    id: uuid::Uuid,
    actor: String,
    from: jiff::Timestamp,
    to: jiff::Timestamp,
    dry_run: bool,
    total: i32,
    dispatched: i32,
    skipped: i32,
    failed: i32,
    status: String,
    error_summary: Option<String>,
    started_at: jiff::Timestamp,
    completed_at: Option<jiff::Timestamp>,
}

impl From<BackfillLogRow> for BackfillSummary {
    fn from(r: BackfillLogRow) -> Self {
        Self {
            id: r.id,
            actor: r.actor,
            from: r.from_ts,
            to: r.to_ts,
            dry_run: r.dry_run,
            total: r.total,
            dispatched: r.dispatched,
            skipped: r.skipped,
            failed: r.failed,
            status: r.status,
            error_summary: r.error_summary,
            started_at: r.started_at,
            completed_at: r.completed_at,
        }
    }
}

/// A single schedule entry in the `GET /admin/schedules` list.
#[derive(Debug, Serialize)]
pub(super) struct ScheduleEntry {
    pub(super) id: uuid::Uuid,
    pub(super) kind: ScheduleKind,
    pub(super) name: String,
    pub(super) schedule_expr: Option<String>,
    /// IANA timezone the cron expression is evaluated in.
    /// Always `"UTC"` for `Schedule::Cron` and non-cron schedules.
    pub(super) timezone: String,
    pub(super) is_paused: bool,
    pub(super) paused_at: Option<jiff::Timestamp>,
    pub(super) paused_by: Option<String>,
    pub(super) pause_reason: Option<String>,
    pub(super) next_run_at: Option<jiff::Timestamp>,
    pub(super) last_run_at: Option<jiff::Timestamp>,
    pub(super) max_active_runs: i32,
    pub(super) catchup: bool,
    pub(super) last_backfill: Option<BackfillSummary>,
    /// Stored workflow input dispatched with every scheduled run (issue #771
    /// AC10: an in-place input edit must be visible on the list/get/patch
    /// responses immediately). `null` when the schedule row carries none.
    pub(super) workflow_input: Option<serde_json::Value>,
    /// Maximum jitter window in seconds. 0 means no jitter.
    pub(super) jitter_secs: i64,
    /// Effective next fire time = `next_run_at` + deterministic jitter offset.
    /// `None` when `next_run_at` is `None` or jitter is zero.
    pub(super) effective_fire_time: Option<jiff::Timestamp>,
    /// Overlap policy for this schedule (e.g. `"skip"`, `"buffer_one"`).
    pub(super) overlap_policy: String,
    /// Number of firings currently buffered (non-zero only for `buffer_one` / `buffer_all`).
    pub(super) buffered_count: usize,
    /// Maximum buffered slots under `buffer_all`. 0 for other policies.
    pub(super) buffer_all_max: i32,
    /// Optional named calendar attached to this schedule (issue #337). `null` = no filtering.
    pub(super) calendar_name: Option<String>,
    /// What to do when the fire date is calendar-excluded (issue #337).
    pub(super) skip_policy: String,
    /// Auto-pause after this many consecutive execution failures (issue #360). `null` = disabled.
    pub(super) consecutive_failure_limit: Option<i32>,
    /// Current consecutive failure count (issue #360). Resets to 0 on success or resume.
    pub(super) consecutive_failure_count: i32,
    /// Timestamp when the schedule was automatically paused (issue #360). `null` = not auto-paused.
    pub(super) auto_paused_at: Option<jiff::Timestamp>,
    /// Absolute UTC cutoff for this schedule (issue #478). `null` = no cutoff (fires forever).
    pub(super) end_at: Option<jiff::Timestamp>,
    /// Total run budget for this schedule (issue #478). `null` = no limit (fires forever).
    pub(super) max_runs: Option<i32>,
    /// Number of executions actually started by this schedule (issue #478).
    pub(super) runs_started: i32,
    /// Derived remaining run budget: `max_runs - runs_started` when `max_runs` is set,
    /// `null` when `max_runs` is `null` (issue #478).
    pub(super) remaining_runs: Option<i32>,
    /// Timestamp when the schedule was exhausted (issue #478). `null` = not yet exhausted.
    pub(super) exhausted_at: Option<jiff::Timestamp>,
    /// Machine-readable exhaustion reason (issue #478). One of `"end_at_reached"` or
    /// `"max_runs_exhausted"`. `null` when not exhausted.
    pub(super) exhausted_reason: Option<String>,
    /// Effective catchup policy for this schedule (issue #484).
    /// One of `"skip_all"`, `"most_recent"`, `"window"`, `"unbounded"`.
    /// Derived from `catchup_policy` column when set, falling back to the `catchup` bool.
    pub(super) catchup_policy_effective: String,
    /// Window duration in seconds for the `"window"` catchup policy (issue #484).
    /// `null` for all other policies.
    pub(super) catchup_window_secs: Option<i64>,
    /// Number of missed slots dropped on the most recent recovery tick (issue #484).
    /// 0 when no recovery has occurred or the policy is `skip_all`/`unbounded`.
    pub(super) catchup_dropped_last_recovery: i32,
    /// Timestamp of the most recent recovery tick that produced drops (issue #484).
    /// `null` when `catchup_dropped_last_recovery` is 0.
    pub(super) last_catchup_at: Option<jiff::Timestamp>,
    /// Schedule-level workflow retry policy (issue #523), `null` when unset.
    /// Exposed so a read-modify-write client can echo it back on the upsert
    /// endpoint without silently clearing the stored policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) retry_policy: Option<autumn_harvest::RetryPolicy>,
    /// Whether this *active* schedule is overdue against its own cadence
    /// (issue #696): `now − next_run_at > grace`. `grace` is the cadence step,
    /// plus the configured jitter, plus the scheduler tick interval. It is
    /// never `true` for a schedule that does not fire on purpose: `is_paused`,
    /// `auto_paused_at`, `Schedule::Manual`, or `end_at`/`max_runs` exhausted.
    /// It is never `true` for one deferring at `max_active_runs` either. The
    /// `harvest.schedule.overdue` gauge is the alertable fleet-wide signal.
    pub(super) overdue: bool,
    /// How long past its scheduled fire this schedule is (`now − next_run_at`)
    /// in whole seconds, or `null` when it is not overdue (issue #696).
    pub(super) overdue_by_secs: Option<i64>,
    /// Effective hard execution timeout of a run this schedule fires (issue
    /// #743), in whole seconds. It comes from the `execution_timeout` of the
    /// registered workflow, or of the DAG's shadow `WorkflowInfo`. `null` when
    /// none is declared or the registry is unavailable.
    pub(super) execution_timeout_secs: Option<i64>,
    /// Effective soft SLA of a run this schedule fires (issue #743), in whole
    /// seconds. It comes from the `sla` of the registered workflow, or of the
    /// DAG's shadow `WorkflowInfo`. It is clamped to `execution_timeout_secs`
    /// (AC5). `null` when none is declared or the registry is unavailable.
    pub(super) sla_secs: Option<i64>,
}

/// Optional request body for `POST /admin/schedules/{id}/pause` and `…/resume`.
#[derive(Debug, Deserialize, Default)]
pub(super) struct PauseResumeRequest {
    #[serde(default)]
    pub(super) reason: Option<String>,
}

/// Resolve a request `jitter_secs`. An omitted value gets `default_schedule_jitter`.
pub(super) fn requested_jitter(
    jitter_secs: Option<u64>,
    schedule: &Schedule,
) -> std::time::Duration {
    jitter_secs.map_or_else(
        || default_schedule_jitter(schedule),
        std::time::Duration::from_secs,
    )
}

/// Request body for `POST /admin/schedules/workflow`.
#[derive(Debug, Deserialize)]
pub(super) struct CreateWorkflowScheduleRequest {
    pub(super) workflow_name: String,
    pub(super) schedule_expr: String,
    /// IANA timezone the cron expression is evaluated in (e.g.
    /// `"America/Los_Angeles"`, `"Europe/London"`, `"UTC"`).
    ///
    /// Defaults to `"UTC"`, preserving the pre-existing behavior.
    /// Ignored for `interval:*` and `manual` expressions.
    #[serde(default = "default_timezone")]
    pub(super) timezone: String,
    #[serde(default)]
    pub(super) input: serde_json::Value,
    #[serde(default)]
    pub(super) catchup: bool,
    #[serde(default = "default_max_active_runs")]
    pub(super) max_active_runs: u32,
    #[serde(default)]
    pub(super) paused: bool,
    #[serde(default = "default_queue_name")]
    pub(super) queue_name: String,
    /// Jitter window in seconds. `0` disables jitter. If the request omits this
    /// field, the schedule gets `default_schedule_jitter` (issue #1792).
    #[serde(default)]
    pub(super) jitter_secs: Option<u64>,
    /// Overlap policy string (e.g. `"skip"`, `"buffer_one"`, `"buffer_all"`,
    /// `"cancel_other"`, `"terminate_other"`, `"allow_all"`). Defaults to `"skip"`.
    #[serde(default = "default_overlap_policy")]
    pub(super) overlap_policy: String,
    /// Maximum buffered slots under `BufferAll`. Defaults to `100`.
    #[serde(default = "default_buffer_all_max")]
    pub(super) buffer_all_max: u32,
    /// Optional named calendar for business-day / holiday filtering (issue #337).
    #[serde(default)]
    pub(super) calendar: Option<String>,
    /// What to do when the fire date is excluded by the calendar.
    /// Valid values: `"skip"`, `"run_next_business_day"`, `"run_prev_business_day"`.
    #[serde(default = "default_skip_policy")]
    pub(super) skip_policy: String,
    /// Auto-pause after this many consecutive `FAILED`/`TIMED_OUT` execution completions.
    /// `null` (the default) disables auto-pause (issue #360).
    #[serde(default)]
    pub(super) consecutive_failure_limit: Option<u32>,
    /// Absolute UTC cutoff for this schedule (issue #478).
    /// When `next_run_at >= end_at` the scheduler stops firing and marks the schedule
    /// exhausted. `null` (the default) = no cutoff.
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    pub(super) end_at: Option<jiff::Timestamp>,
    /// Total run budget for this schedule (issue #478).
    /// Once `runs_started` reaches `max_runs` the schedule is exhausted. `null` = no limit.
    #[serde(default)]
    pub(super) max_runs: Option<u32>,
    /// Bounded catchup policy mode (issue #484): one of `"skip_all"`,
    /// `"most_recent"`, `"window"`, `"unbounded"`. When omitted the legacy
    /// `catchup` bool governs catchup behaviour and the policy columns are left
    /// NULL. `"window"` additionally reads `catchup_window_secs`.
    ///
    /// As with every field on this upsert endpoint, omitting it on an update
    /// resets the stored policy to "unset" (legacy-bool semantics). Send the
    /// mode explicitly to keep a bounded policy.
    #[serde(default)]
    pub(super) catchup_policy: Option<String>,
    /// Window length in seconds for `catchup_policy = "window"` (issue #484).
    /// Ignored for every other mode. `null`/omitted defaults to `0`.
    #[serde(default)]
    pub(super) catchup_window_secs: Option<i64>,
    /// Schedule-level workflow retry policy (issue #523). When set, scheduler
    /// fires, backfills, and trigger-now runs for this schedule auto-retry a
    /// `FAILED` run per this policy (taking precedence over the workflow-type
    /// default). As with every field on this upsert endpoint, omitting it on
    /// an update resets the stored policy to NULL. The workflow-type default
    /// then applies. Send it explicitly to keep a schedule policy.
    #[serde(default)]
    pub(super) retry_policy: Option<autumn_harvest::RetryPolicy>,
}

/// Deserialize helper for tri-state PATCH fields.
///
/// An absent field gives `None` via `#[serde(default)]` ("leave unchanged").
/// An explicit JSON `null` gives `Some(None)` ("clear to NULL"). A value gives
/// `Some(Some(v))`.
#[allow(clippy::option_option)] // deliberate serde tri-state: absent vs null vs value
pub fn deserialize_tristate<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: serde::Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

/// Request body for `PATCH /admin/schedules/{id}` (issue #771).
///
/// Every field is optional — only provided fields change. Nullable fields
/// (`calendar`, `consecutive_failure_limit`, `end_at`, `max_runs`,
/// `catchup_policy`, `retry_policy`) are tri-state: absent = unchanged,
/// explicit JSON `null` = clear.
///
/// `workflow_name` is accepted only so the handler can reject it with a
/// targeted 400. The workflow type of a schedule is not editable. A new type
/// is a new schedule.
///
/// `Option<Option<T>>` (`clippy::option_option`) is the serde double-`Option`
/// PATCH idiom. The outer `Option` tells an absent field from an explicit
/// JSON `null`, as in the core `WorkflowSchedulePatch` contract.
///
/// `deny_unknown_fields`: every field is optional. So a misspelled field name
/// (`"scheduleexpr"`) would otherwise give an all-`None` body. That is a
/// silent 200 no-op with a SUCCEEDED audit row. The handler's
/// `Result<Json<…>, JsonRejection>` extractor turns the rejection into a 400
/// (see [`update_schedule_handler`]).
#[allow(clippy::option_option)]
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct UpdateWorkflowScheduleRequest {
    /// NOT editable — present in the struct only to produce a targeted 400.
    pub(super) workflow_name: Option<String>,
    /// New schedule expression, mirroring the create vocabulary:
    /// bare cron / `cron:<expr>` / `cron_tz:<tz>:<expr>` / `interval:<secs>` /
    /// `manual`.
    pub(super) schedule_expr: Option<String>,
    /// New IANA timezone for the cron expression. When provided without
    /// `schedule_expr`, the stored cron expression is re-anchored in this
    /// timezone. Ignored for interval/manual schedules (mirrors create).
    pub(super) timezone: Option<String>,
    pub(super) input: Option<serde_json::Value>,
    pub(super) catchup: Option<bool>,
    pub(super) max_active_runs: Option<u32>,
    pub(super) queue_name: Option<String>,
    pub(super) jitter_secs: Option<u64>,
    pub(super) overlap_policy: Option<String>,
    pub(super) buffer_all_max: Option<u32>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    pub(super) calendar: Option<Option<String>>,
    pub(super) skip_policy: Option<String>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    pub(super) consecutive_failure_limit: Option<Option<u32>>,
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::tristate"
    )]
    pub(super) end_at: Option<Option<jiff::Timestamp>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    pub(super) max_runs: Option<Option<u32>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    pub(super) catchup_policy: Option<Option<String>>,
    pub(super) catchup_window_secs: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    pub(super) retry_policy: Option<Option<autumn_harvest::RetryPolicy>>,
    /// Delete the stored override of a code-declared schedule before the
    /// other fields apply (issue #2386). With no other field, the schedule
    /// returns to its code value.
    #[serde(default)]
    pub(super) clear_override: bool,
    /// The operator's reason, stored with the override of a code-declared
    /// schedule (issue #2386).
    pub(super) reason: Option<String>,
}

impl UpdateWorkflowScheduleRequest {
    /// Whether the request edits a field, beyond `clear_override` and `reason`.
    pub(super) const fn has_edit_fields(&self) -> bool {
        self.workflow_name.is_some()
            || self.schedule_expr.is_some()
            || self.timezone.is_some()
            || self.input.is_some()
            || self.catchup.is_some()
            || self.max_active_runs.is_some()
            || self.queue_name.is_some()
            || self.jitter_secs.is_some()
            || self.overlap_policy.is_some()
            || self.buffer_all_max.is_some()
            || self.calendar.is_some()
            || self.skip_policy.is_some()
            || self.consecutive_failure_limit.is_some()
            || self.end_at.is_some()
            || self.max_runs.is_some()
            || self.catchup_policy.is_some()
            || self.catchup_window_secs.is_some()
            || self.retry_policy.is_some()
    }
}

fn default_queue_name() -> String {
    "default".to_string()
}

pub(super) fn default_timezone() -> String {
    "UTC".to_string()
}

pub(super) const fn default_max_active_runs() -> u32 {
    1
}

pub(super) fn default_overlap_policy() -> String {
    "skip".to_string()
}

pub(super) fn default_skip_policy() -> String {
    "skip".to_string()
}

pub(super) const fn default_buffer_all_max() -> u32 {
    100
}
