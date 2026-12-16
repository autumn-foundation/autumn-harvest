//! Diesel model structs mapping to harvest_* tables.
//!
//! Each table has two variants:
//! - Full struct (`Queryable` + `Selectable`) for reads
//! - `New*` struct (`Insertable`) for inserts — only the fields we supply,
//!   letting Postgres fill in defaults.

use diesel::prelude::*;
use uuid::Uuid;

use crate::schema::harvest_workflow_executions_unmapped as unmapped;
use crate::schema::{
    harvest_admission_gates, harvest_api_tokens, harvest_audit_export_cursor, harvest_audit_log,
    harvest_backfill_log, harvest_batch_jobs, harvest_build_compat, harvest_build_policies,
    harvest_calendar_exclusions, harvest_calendars, harvest_completion_deliveries,
    harvest_completion_trigger_fires, harvest_completion_trigger_outbox,
    harvest_completion_triggers, harvest_cross_shard_children, harvest_dead_letters,
    harvest_events, harvest_execution_summaries, harvest_external_tasks, harvest_mutex_locks,
    harvest_mutex_waiters, harvest_payload_refs, harvest_rate_limit_buckets,
    harvest_schedule_decisions, harvest_schedules, harvest_sessions, harvest_signals,
    harvest_stream_chunks, harvest_task_queue, harvest_timers, harvest_wasm_modules,
    harvest_workers, harvest_workflow_executions, harvest_workflow_logs,
};
use crate::schema::{
    harvest_schedules_ext, harvest_task_queue_ext, harvest_workflow_executions_ext,
};
use crate::shared_json::SharedJson;

// ── Calendar ──────────────────────────────────────────────────────────────────

/// A named calendar row from `harvest_calendars`.
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_calendars)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestCalendar {
    pub id: Uuid,
    pub name: String,
    pub description: Option<String>,
    /// `true` for built-in calendars that operators cannot delete.
    pub built_in: bool,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
}

/// Insert struct for creating a new calendar.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_calendars)]
pub struct NewHarvestCalendar<'a> {
    pub id: Uuid,
    pub name: &'a str,
    pub description: Option<&'a str>,
    pub built_in: bool,
}

/// A single date exclusion row from `harvest_calendar_exclusions`.
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_calendar_exclusions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestCalendarExclusion {
    pub id: Uuid,
    pub calendar_name: String,
    #[diesel(deserialize_as = jiff_diesel::Date)]
    pub excluded_date: jiff::civil::Date,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
}

/// Insert struct for adding a date to a calendar's exclusion set.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_calendar_exclusions)]
pub struct NewHarvestCalendarExclusion<'a> {
    pub calendar_name: &'a str,
    #[diesel(serialize_as = jiff_diesel::Date)]
    pub excluded_date: jiff::civil::Date,
}

// ── WorkflowExecution ─────────────────────────────────────────────────────────

/// A single workflow execution instance (one row per run).
#[derive(Debug, Clone, Identifiable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_workflow_executions)]
pub struct WorkflowExecution {
    pub id: Uuid,
    pub workflow_name: String,
    pub workflow_id: String,
    pub run_id: Uuid,
    pub shard_id: i32,
    pub state: String,
    pub input: serde_json::Value,
    pub output: Option<serde_json::Value>,
    pub error: Option<String>,
    pub parent_id: Option<Uuid>,
    pub sticky_worker_id: Option<String>,
    pub queue_name: String,
    pub started_at: jiff::Timestamp,
    pub completed_at: Option<jiff::Timestamp>,
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub execution_timeout: Option<jiff::SignedDuration>,
    /// Absolute UTC deadline for execution-level timeout (issue #243).
    /// Computed at start as `started_at + execution_timeout`. NULL = no deadline.
    pub deadline_at: Option<jiff::Timestamp>,
    /// Chain-scoped lifetime cap DURATION (issue #617). Distinct from the per-run
    /// `execution_timeout`: anchored at the chain-origin start and carried verbatim
    /// across every continue-as-new. `None` = no chain cap configured.
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub chain_execution_timeout: Option<jiff::SignedDuration>,
    /// Absolute UTC chain deadline (issue #617). Computed at the chain-origin start
    /// as `started_at + chain_execution_timeout` and copied verbatim into every
    /// continue-as-new successor (never recomputed). `None` = no chain cap.
    pub chain_deadline_at: Option<jiff::Timestamp>,
    pub memo: Option<serde_json::Value>,
    pub search_attrs: Option<serde_json::Value>,
    pub created_at: jiff::Timestamp,
    /// Build ID assigned at workflow start time (issue #171). `None` = pre-policy.
    pub assigned_build_id: Option<String>,
    /// Parent-close policy for detached children (issue #347). `None` = awaited.
    pub parent_close_policy: Option<String>,
    pub owner: Option<String>,
    pub runbook_url: Option<String>,
    pub severity: Option<String>,
    /// Wall-clock instant the active pause was applied (issue #383). `None` = not paused.
    pub paused_at: Option<jiff::Timestamp>,
    /// Optional operator-supplied pause reason (issue #383).
    pub pause_reason: Option<String>,
    /// Identity that requested the active pause (issue #383).
    pub pause_actor: Option<String>,
    /// Last-write-wins human-readable status string set by the workflow author
    /// via `ctx.set_current_details(...)` (issue #473). `None` = never set.
    pub current_details: Option<String>,
    /// Ambient string key-value context attached at start and propagated to all
    /// activities and child workflows (issue #481). `None` = empty map.
    /// Skipped in serde output: raw header values may contain auth tokens or
    /// tenant secrets and must not be exposed via management API responses.
    #[serde(skip)]
    pub context_headers: Option<serde_json::Value>,
    /// Optional declared SLA budget for soft breach signal (issue #487).
    /// Stored so continue-as-new / reset can re-anchor per run. `None` = no SLA.
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub sla: Option<jiff::SignedDuration>,
    /// Absolute UTC deadline for soft SLA enforcement (issue #487).
    /// Computed at start as `started_at + sla`. `None` = no SLA declared.
    pub sla_deadline_at: Option<jiff::Timestamp>,
    /// Whether the soft SLA deadline has been breached (issue #487).
    /// Set exactly once by the scanner; never by the workflow engine.
    pub sla_breached: bool,
    /// Wall-clock instant the SLA was first detected as breached (issue #487).
    /// `None` when `sla_breached = false`.
    pub sla_breached_at: Option<jiff::Timestamp>,
    /// Schedule that fired this execution (issue #488). `None` for manual starts.
    pub schedule_id: Option<Uuid>,
    /// Logical schedule slot this run fires for (issue #488); carryover is ordered by
    /// this, not `completed_at`. `None` for manual starts.
    pub scheduled_for: Option<jiff::Timestamp>,
    /// Attempt number of this execution in its retry chain (issue #523). 1 = first attempt.
    pub workflow_attempt: i32,
    /// Frozen effective retry policy for this execution (issue #523). NULL = no auto-retry.
    pub workflow_retry_policy: Option<serde_json::Value>,
    /// ID of the previous failed execution in this retry chain (issue #523). NULL for first attempt.
    pub retry_of_exec_id: Option<Uuid>,
    /// Dispatch origin (issue #534): `scheduled` / `backfill` / `manual_trigger` for
    /// schedule-attributed runs, `None` for all non-scheduled runs. Metadata only.
    pub origin: Option<String>,
    /// Wall-clock of the most recent replay-non-determinism block observation
    /// (issue #603). `None` = not blocked; state stays RUNNING while blocked.
    pub nd_blocked_at: Option<jiff::Timestamp>,
    /// Divergence error string from the most recent blocked cycle (issue #603).
    pub nd_block_reason: Option<String>,
    /// Consecutive block entries for the current divergence incident (issue
    /// #603). Drives the re-dispatch backoff; reset to 0 on a clean cycle.
    pub nd_block_count: i32,
    /// Per-execution completion-callback targets (issue #605): a JSON array
    /// of `{url, filter}` objects. `None` = no per-execution targets; the
    /// effective set is still the union with any builder-wide defaults.
    pub completion_callbacks: Option<serde_json::Value>,
    /// Predecessor execution in a continue-as-new chain (issue #701). `None` for
    /// the first run in a chain and for all non-continued runs.
    pub continued_from_exec_id: Option<Uuid>,
    /// The first (origin) execution of this continue-as-new chain (issue #701).
    /// Set on every successor to the chain head. `None` for the origin run and
    /// all non-continued runs.
    pub first_exec_id: Option<Uuid>,
    /// Wall-clock the per-execution legal hold was placed (issue #747).
    /// `None` = no hold. A hold is ACTIVE when this is non-`None` and
    /// `legal_hold_until` is `None` or in the future. An active hold exempts
    /// this execution's history from retention deletion and PII erasure.
    pub legal_hold_set_at: Option<jiff::Timestamp>,
    /// Optional auto-expiry for the legal hold (issue #747). `None` =
    /// indefinite; a past value means the hold is inactive again.
    pub legal_hold_until: Option<jiff::Timestamp>,
    /// Operator-supplied justification for the legal hold (issue #747).
    pub legal_hold_reason: Option<String>,
    /// Principal that placed the legal hold (issue #747, audit trail).
    pub legal_hold_actor: Option<String>,
    /// Workflow-start provenance classifier (issue #740): a bounded `snake_case`
    /// source string. `None` for pre-upgrade rows, reported as "unknown" in the
    /// serialized form. Distinct from `origin` (issue #534); never read on replay.
    #[serde(serialize_with = "serialize_start_source_or_unknown")]
    pub start_source: Option<String>,
    /// Optional correlation reference for the start source (issue #740), e.g. the
    /// triggering execution id or schedule id. `None` when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_source_ref: Option<String>,
    /// Optional human/operator attribution for the start (issue #740). `None`
    /// when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_by: Option<String>,
    /// Wall-clock the operator early-warning soft threshold was first crossed
    /// for this execution's recorded history size (issue #704). `None` = not
    /// yet warned. Never read on replay.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub history_bloat_warned_at: Option<jiff::Timestamp>,
    /// Operator-mutable free-text triage note (issue #759). `None` = no note.
    /// Metadata only -- never read on replay, never set at insert time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub triage_note: Option<String>,
    /// Resolved per-tenant quota key (issue #946), stamped at admission time
    /// from the workflow type's declared `QuotaPolicy::key_expr` resolved
    /// against the start input. `None` when the workflow type declares no
    /// quota policy, or the key expression could not be resolved from the
    /// input. Never read on replay -- purely an admission-time bookkeeping
    /// column that backs the `harvest_workflow_executions` quota-usage
    /// aggregate queries in `quota.rs`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quota_key: Option<String>,
    /// Forwarding pointer for a shard-rebalanced execution (issue #964): the
    /// shard this run now physically lives on, after an operator migrated it
    /// off this one. Non-NULL exactly when `state = 'MIGRATED'`, and `None` for
    /// every execution that never moved. The `ExecutionId` is never re-minted
    /// by a migration, so an id captured before the move still routes to this
    /// row and resolves through this column.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub migrated_to_shard: Option<i32>,
    /// Wall-clock of the cutover commit that sealed this row (issue #964).
    /// Non-NULL exactly when `state = 'MIGRATED'`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub migrated_at: Option<jiff::Timestamp>,
    /// Wall-clock a reconciler observed this seal's live copy as terminal
    /// (issue #1317). `None` until observed; non-`None` releases the row
    /// from active-conflict classification without changing `state`, so
    /// retention and erasure keep treating it as a `MIGRATED` seal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub migrated_run_terminal_at: Option<jiff::Timestamp>,
    /// The shard-rebalance markers (issue #2492).
    ///
    /// They sit outside both `table!` declarations of the table. `flatten`
    /// keeps their JSON keys at the top level, as before.
    #[serde(flatten)]
    pub rebalance: RebalanceMarkers,
    /// Verified tenant of the run (issue #1977). `None` means no tenant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
}

impl WorkflowExecution {
    /// Decode the codec columns in place: `input`, `output` and `memo`
    /// (issue #1979).
    ///
    /// Call this before the engine reads a column's meaning. A value that is
    /// not an envelope stays as it is.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::decode_column`](crate::payload_codec::PayloadCodecs::decode_column).
    /// On error the row is left unchanged.
    pub fn decode_columns(
        &mut self,
        codecs: &crate::payload_codec::PayloadCodecs,
    ) -> crate::error::HarvestResult<()> {
        let input = codecs.decode_column(&self.input)?;
        let output = codecs.decode_column_opt(self.output.as_ref())?;
        let memo = codecs.decode_column_opt(self.memo.as_ref())?;
        self.input = input;
        self.output = output;
        self.memo = memo;
        Ok(())
    }
}

impl WorkflowExecution {
    /// The state a reuse-policy decision should judge this row by (fresh
    /// review, P2 follow-up).
    ///
    /// `state` stays `MIGRATED` forever once a run rebalances, even after a
    /// reconciler observes the live copy finish. A caller that needs to
    /// distinguish a failed live copy (`AllowDuplicateFailedOnly` should
    /// replace) from a successful one (it should attach) cannot read
    /// `state` for that. It reads `migrated_run_terminal_state` instead,
    /// falling back to `state` itself when the row is not a reconciled
    /// `MIGRATED` seal, or was reconciled before this column existed.
    #[must_use]
    pub fn effective_terminal_state(&self) -> &str {
        if self.state == "MIGRATED" {
            self.rebalance
                .migrated_run_terminal_state
                .as_deref()
                .unwrap_or(&self.state)
        } else {
            &self.state
        }
    }
}

/// The shard-rebalance columns of `harvest_workflow_executions` (issue #2492).
///
/// Both `table!` declarations of the table leave these columns out. Each
/// field selects through a typed fragment in
/// [`crate::schema::harvest_workflow_executions_unmapped`].
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Queryable,
    Selectable,
    serde::Serialize,
    serde::Deserialize,
)]
#[diesel(table_name = harvest_workflow_executions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct RebalanceMarkers {
    /// Every shard that previously hosted this execution (issue #964), oldest
    /// first, as a JSON array of shard ids. `None` for a run that never moved.
    ///
    /// The array plus the shard of this row is the complete set of shards
    /// that still hold a copy of the run. A cross-residence payload erasure
    /// traverses that set. `migrated_to_shard` collapses hops, so it cannot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[diesel(select_expression = unmapped::migrated_from_shards())]
    #[diesel(select_expression_type = unmapped::types::MigratedFromShards)]
    pub migrated_from_shards: Option<serde_json::Value>,
    /// The terminal state of the live copy (issue #1317).
    ///
    /// The reconciler writes it with `migrated_run_terminal_at`. The `state`
    /// of a seal stays `MIGRATED` forever. A reuse-policy decision reads this
    /// field instead. See [`WorkflowExecution::effective_terminal_state`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[diesel(select_expression = unmapped::migrated_run_terminal_state())]
    #[diesel(select_expression_type = unmapped::types::MigratedRunTerminalState)]
    pub migrated_run_terminal_state: Option<String>,
    /// The state a shard-rebalance staging vacate sealed over (issue #1317).
    ///
    /// It is `Some` only while the migration that vacated this row is in
    /// flight. An abort restores `state` to this value and clears it. A
    /// successful cutover clears it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[diesel(select_expression = unmapped::staging_vacated_state())]
    #[diesel(select_expression_type = unmapped::types::StagingVacatedState)]
    pub staging_vacated_state: Option<String>,
    /// The execution id of the migration whose staging vacated this row
    /// (issue #1596). It is `Some` exactly when `staging_vacated_state` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[diesel(select_expression = unmapped::staging_vacated_by())]
    #[diesel(select_expression_type = unmapped::types::StagingVacatedBy)]
    pub staging_vacated_by: Option<Uuid>,
}

/// Serialize a nullable `start_source` column, reporting a `None` (pre-upgrade /
/// unclassified) row as the literal `"unknown"` string (issue #740, AC4).
// `serialize_with` requires the `&Option<String>` signature exactly.
#[allow(clippy::ref_option)]
fn serialize_start_source_or_unknown<S>(
    value: &Option<String>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.serialize_str(value.as_deref().unwrap_or("unknown"))
}

/// Insert struct for creating a new workflow execution.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct NewWorkflowExecution<'a> {
    pub id: Uuid,
    pub workflow_name: &'a str,
    pub workflow_id: &'a str,
    pub run_id: Uuid,
    pub shard_id: i32,
    pub input: SharedJson,
    pub parent_id: Option<Uuid>,
    pub queue_name: &'a str,
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub execution_timeout: Option<jiff::SignedDuration>,
    /// Absolute UTC deadline for execution-level timeout (issue #243).
    /// NULL = no deadline enforced.
    pub deadline_at: Option<jiff::Timestamp>,
    /// Chain-scoped lifetime cap DURATION (issue #617). `None` = no chain cap.
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub chain_execution_timeout: Option<jiff::SignedDuration>,
    /// Absolute UTC chain deadline (issue #617). Anchored at the chain-origin
    /// start and carried verbatim across continue-as-new. `None` = no chain cap.
    pub chain_deadline_at: Option<jiff::Timestamp>,
    pub memo: Option<serde_json::Value>,
    pub search_attrs: Option<serde_json::Value>,
    /// Build ID from the active build policy for this queue at start time.
    pub assigned_build_id: Option<String>,
    /// Parent-close policy for detached children (issue #347). `None` = awaited.
    pub parent_close_policy: Option<String>,
    pub owner: Option<&'a str>,
    pub runbook_url: Option<&'a str>,
    pub severity: Option<&'a str>,
    /// Ambient context headers (issue #481). `None` = no headers.
    pub context_headers: Option<serde_json::Value>,
    /// Optional declared SLA budget (issue #487). NULL = no SLA.
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub sla: Option<jiff::SignedDuration>,
    /// Absolute UTC SLA deadline (issue #487). NULL = no SLA.
    pub sla_deadline_at: Option<jiff::Timestamp>,
    /// Schedule that fired this execution (issue #488). `None` for manual starts.
    pub schedule_id: Option<Uuid>,
    /// Logical schedule slot this run fires for (issue #488); carryover is ordered by
    /// this, not `completed_at`. `None` for manual starts.
    pub scheduled_for: Option<jiff::Timestamp>,
    /// Attempt number of this execution in its retry chain (issue #523). 1 = first attempt.
    pub workflow_attempt: i32,
    /// Frozen effective retry policy for this execution (issue #523). NULL = no auto-retry.
    pub workflow_retry_policy: Option<serde_json::Value>,
    /// ID of the previous failed execution in this retry chain (issue #523). NULL for first attempt.
    pub retry_of_exec_id: Option<Uuid>,
    /// Dispatch origin (issue #534): `scheduled` / `backfill` / `manual_trigger` for
    /// schedule-attributed runs, `None` for all non-scheduled runs. Metadata only.
    pub origin: Option<&'a str>,
    /// Per-execution completion-callback targets (issue #605). `None` = none configured.
    pub completion_callbacks: Option<serde_json::Value>,
    /// Predecessor execution in a continue-as-new chain (issue #701). `None`
    /// except when inserting a continue-as-new successor.
    pub continued_from_exec_id: Option<Uuid>,
    /// First (origin) execution of this continue-as-new chain (issue #701).
    /// `None` except when inserting a continue-as-new successor.
    pub first_exec_id: Option<Uuid>,
    /// Workflow-start provenance classifier (issue #740): a bounded `snake_case`
    /// source string. `None` = unclassified. Distinct from `origin` (issue #534).
    pub start_source: Option<&'a str>,
    /// Optional correlation reference for the start source (issue #740). `None`
    /// when absent.
    pub start_source_ref: Option<&'a str>,
    /// Optional human/operator attribution for the start (issue #740). `None`
    /// when absent.
    pub started_by: Option<&'a str>,
    /// Resolved per-tenant quota key (issue #946). `None` when the workflow
    /// type declares no `QuotaPolicy`, or its key expression could not be
    /// resolved against the start input. Stamped once at insert time;
    /// required for the quota-usage aggregate queries in `quota.rs` to find
    /// this execution's active-executions/history-bytes contribution.
    pub quota_key: Option<&'a str>,
    /// Verified tenant of the run (issue #1977). `None` means no tenant.
    /// The start path sets it from [`crate::StartWorkflowParams::tenant`].
    /// Every path that derives a run from another run copies it.
    pub tenant: Option<&'a str>,
}

crate::split_queryable!(
    WorkflowExecution,
    core harvest_workflow_executions {
        id: Uuid,
        workflow_name: String,
        workflow_id: String,
        shard_id: i32,
        state: String,
        input: serde_json::Value,
        output: Option<serde_json::Value>,
        error: Option<String>,
        parent_id: Option<Uuid>,
        sticky_worker_id: Option<String>,
        queue_name: String,
        started_at: jiff::Timestamp as crate::time::sql::SqlTimestamp,
        completed_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        execution_timeout: Option<jiff::SignedDuration> as crate::time::sql::NullablePgDuration,
        deadline_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        search_attrs: Option<serde_json::Value>,
        created_at: jiff::Timestamp as crate::time::sql::SqlTimestamp,
        parent_close_policy: Option<String>,
        owner: Option<String>,
        severity: Option<String>,
        paused_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        pause_reason: Option<String>,
        pause_actor: Option<String>,
        sla: Option<jiff::SignedDuration> as crate::time::sql::NullablePgDuration,
        schedule_id: Option<Uuid>,
        retry_of_exec_id: Option<Uuid>,
        nd_blocked_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        nd_block_count: i32,
        legal_hold_until: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        start_source: Option<String>,
        migrated_run_terminal_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        tenant: Option<String>,
    },
    ext harvest_workflow_executions_ext {
        run_id: Uuid,
        chain_execution_timeout: Option<jiff::SignedDuration> as crate::time::sql::NullablePgDuration,
        chain_deadline_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        memo: Option<serde_json::Value>,
        assigned_build_id: Option<String>,
        runbook_url: Option<String>,
        current_details: Option<String>,
        context_headers: Option<serde_json::Value>,
        sla_deadline_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        sla_breached: bool,
        sla_breached_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        scheduled_for: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        workflow_attempt: i32,
        workflow_retry_policy: Option<serde_json::Value>,
        origin: Option<String>,
        nd_block_reason: Option<String>,
        completion_callbacks: Option<serde_json::Value>,
        continued_from_exec_id: Option<Uuid>,
        first_exec_id: Option<Uuid>,
        legal_hold_set_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        legal_hold_reason: Option<String>,
        legal_hold_actor: Option<String>,
        start_source_ref: Option<String>,
        started_by: Option<String>,
        history_bloat_warned_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        triage_note: Option<String>,
        quota_key: Option<String>,
        migrated_to_shard: Option<i32>,
        migrated_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
    },
    embed {
        rebalance: RebalanceMarkers,
    }
);

crate::split_insertable!(
    mod new_workflow_execution_insert,
    NewWorkflowExecution<'a>,
    core harvest_workflow_executions {
        id: Uuid,
        workflow_name: &'a str,
        workflow_id: &'a str,
        shard_id: i32,
        input: SharedJson,
        parent_id: Option<Uuid>,
        queue_name: &'a str,
        execution_timeout: Option<jiff::SignedDuration> as crate::time::sql::PgDuration,
        deadline_at: Option<jiff::Timestamp> as crate::time::sql::SqlTimestamp,
        search_attrs: Option<serde_json::Value>,
        parent_close_policy: Option<String>,
        owner: Option<&'a str>,
        severity: Option<&'a str>,
        sla: Option<jiff::SignedDuration> as crate::time::sql::PgDuration,
        schedule_id: Option<Uuid>,
        retry_of_exec_id: Option<Uuid>,
        start_source: Option<&'a str>,
        tenant: Option<&'a str>,
    },
    ext harvest_workflow_executions_ext {
        run_id: Uuid,
        chain_execution_timeout: Option<jiff::SignedDuration> as crate::time::sql::PgDuration,
        chain_deadline_at: Option<jiff::Timestamp> as crate::time::sql::SqlTimestamp,
        memo: Option<serde_json::Value>,
        assigned_build_id: Option<String>,
        runbook_url: Option<&'a str>,
        context_headers: Option<serde_json::Value>,
        sla_deadline_at: Option<jiff::Timestamp> as crate::time::sql::SqlTimestamp,
        scheduled_for: Option<jiff::Timestamp> as crate::time::sql::SqlTimestamp,
        workflow_attempt: i32,
        workflow_retry_policy: Option<serde_json::Value>,
        origin: Option<&'a str>,
        completion_callbacks: Option<serde_json::Value>,
        continued_from_exec_id: Option<Uuid>,
        first_exec_id: Option<Uuid>,
        start_source_ref: Option<&'a str>,
        started_by: Option<&'a str>,
        quota_key: Option<&'a str>,
    },
);

// ── HarvestEvent ──────────────────────────────────────────────────────────────

/// A single event in the workflow execution history (append-only).
#[derive(
    Debug,
    Clone,
    Queryable,
    QueryableByName,
    Selectable,
    Identifiable,
    serde::Serialize,
    serde::Deserialize,
)]
#[diesel(table_name = harvest_events)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestEvent {
    pub id: i64,
    pub workflow_exec_id: Uuid,
    pub event_id: i32,
    pub event_type: String,
    pub event_data: serde_json::Value,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub timestamp: jiff::Timestamp,
}

/// Insert struct for appending a new event to a workflow's history.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_events)]
pub struct NewHarvestEvent<'a> {
    pub workflow_exec_id: Uuid,
    pub event_id: i32,
    pub event_type: &'a str,
    pub event_data: serde_json::Value,
}

/// The `event_data` of one appended event, in the form the encoder gave.
///
/// The append path writes most events straight to JSON text (issue #2804).
/// The text needs no copy of a payload tree. An offloaded or patched row
/// still edits a `Value`, so that form stays too. Both bind as `jsonb`.
#[derive(Debug, diesel::expression::AsExpression)]
#[diesel(sql_type = diesel::sql_types::Jsonb)]
pub(crate) enum EventJson {
    /// Encoded JSON text, from `PayloadCodecs::encode_event_json`.
    Text(Vec<u8>),
    /// An encoded JSON value.
    Value(serde_json::Value),
}

impl diesel::serialize::ToSql<diesel::sql_types::Jsonb, diesel::pg::Pg> for EventJson {
    fn to_sql<'b>(
        &'b self,
        out: &mut diesel::serialize::Output<'b, '_, diesel::pg::Pg>,
    ) -> diesel::serialize::Result {
        use std::io::Write;
        match self {
            Self::Text(text) => {
                // The binary `jsonb` form is a version byte, then the text.
                out.write_all(&[JSONB_BINARY_VERSION])?;
                out.write_all(text)?;
                Ok(diesel::serialize::IsNull::No)
            }
            Self::Value(value) => <serde_json::Value as diesel::serialize::ToSql<
                diesel::sql_types::Jsonb,
                diesel::pg::Pg,
            >>::to_sql(value, out),
        }
    }
}

/// The version byte of the binary `jsonb` wire form. Postgres accepts only 1.
const JSONB_BINARY_VERSION: u8 = 1;

/// The row that the append path inserts into `harvest_events` (issue #2804).
///
/// It has the columns of [`NewHarvestEvent`], but its `event_data` can be
/// JSON text. A test in `store.rs` pins both column counts.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_events)]
pub(crate) struct EventInsertRow<'a> {
    pub(crate) workflow_exec_id: Uuid,
    pub(crate) event_id: i32,
    pub(crate) event_type: &'a str,
    pub(crate) event_data: EventJson,
}

impl<'a> From<NewHarvestEvent<'a>> for EventInsertRow<'a> {
    fn from(row: NewHarvestEvent<'a>) -> Self {
        Self {
            workflow_exec_id: row.workflow_exec_id,
            event_id: row.event_id,
            event_type: row.event_type,
            event_data: EventJson::Value(row.event_data),
        }
    }
}

// ── PayloadRef ────────────────────────────────────────────────────────────────

/// A reference from a workflow execution to an offloaded payload blob (issue #524).
#[derive(Debug, Clone, Queryable, Selectable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_payload_refs)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestPayloadRef {
    pub blob_key: String,
    pub workflow_exec_id: Uuid,
    pub store_id: String,
    pub byte_len: i64,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
}

/// Insert struct for recording a new offloaded-payload reference.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_payload_refs)]
pub struct NewHarvestPayloadRef {
    pub blob_key: String,
    pub workflow_exec_id: Uuid,
    pub store_id: String,
    pub byte_len: i64,
}

// ── TaskQueueItem ─────────────────────────────────────────────────────────────

/// A pending or in-progress task in the work queue.
#[derive(Debug, Clone, QueryableByName, Identifiable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_task_queue)]
pub struct TaskQueueItem {
    pub id: Uuid,
    pub queue_name: String,
    pub task_type: String,
    pub workflow_exec_id: Option<Uuid>,
    pub activity_name: Option<String>,
    pub activity_id: Option<Uuid>,
    pub input: serde_json::Value,
    pub state: String,
    pub priority: i32,
    pub worker_id: Option<String>,
    pub attempt: i32,
    pub max_attempts: i32,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub scheduled_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub started_at: Option<jiff::Timestamp>,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub completed_at: Option<jiff::Timestamp>,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub last_heartbeat_at: Option<jiff::Timestamp>,
    pub heartbeat_details: Option<serde_json::Value>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Interval>)]
    #[diesel(deserialize_as = crate::time::sql::NullablePgDuration)]
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub heartbeat_timeout: Option<jiff::SignedDuration>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Interval>)]
    #[diesel(deserialize_as = crate::time::sql::NullablePgDuration)]
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub start_to_close: Option<jiff::SignedDuration>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Interval>)]
    #[diesel(deserialize_as = crate::time::sql::NullablePgDuration)]
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub schedule_to_start: Option<jiff::SignedDuration>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
    pub retry_policy: Option<serde_json::Value>,
    pub output: Option<serde_json::Value>,
    pub error: Option<String>,
    pub sticky_worker_id: Option<String>,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub sticky_until: Option<jiff::Timestamp>,
    #[diesel(deserialize_as = crate::time::sql::NullablePgDuration)]
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub sticky_timeout: Option<jiff::SignedDuration>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
    pub trace_context: Option<serde_json::Value>,
    /// Cluster-wide concurrency group key. NULL = no cap enforced.
    pub concurrency_key: Option<String>,
    /// Maximum concurrent RUNNING tasks allowed for this `concurrency_key`.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Int4>)]
    pub concurrency_cap: Option<i32>,
    /// Build ID required to claim this task (issue #171). NULL = any worker.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub required_build_id: Option<String>,
    /// Optional rate limit key to throttle execution throughput.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub rate_limit_key: Option<String>,
    /// Consecutive worker crashes attributed to this task (issue #367).
    ///
    /// Incremented each time the orphan-reclaim scanner reclaims this row from
    /// a dead worker without it having completed. When it reaches the
    /// configured poison-pill threshold the task is quarantined to the DLQ.
    pub crash_strikes: i32,
    /// Absolute UTC deadline for the total activity lifetime across all retry
    /// attempts (issue #378). Set once at initial enqueue; never refreshed on
    /// retry. NULL = no total deadline (unbounded retries).
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub schedule_to_close_at: Option<jiff::Timestamp>,
    /// Structured capability requirements JSONB payload (issue #382).
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
    pub required_capabilities: Option<serde_json::Value>,
    /// Ambient context headers propagated from the parent workflow (issue #481).
    #[serde(skip)]
    pub context_headers: Option<serde_json::Value>,
    /// Row insert time (issue #501 review). `None` for pre-upgrade rows.
    ///
    /// The schedule-to-start SLI uses `GREATEST(scheduled_at, created_at)` as
    /// the true eligibility. That corrects an immediate task's backdated
    /// `scheduled_at` to its insert time. A delayed/retried task keeps its
    /// explicit future `scheduled_at`. The SLI falls back to `scheduled_at`
    /// when this is `None`.
    #[serde(default)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub created_at: Option<jiff::Timestamp>,
    /// Durable "please wake this task" flag (dropped-wake fix, issue #601 CI
    /// hardening). See `wake_workflow_task`/`park_workflow_task` in `queue.rs`.
    #[serde(default)]
    #[diesel(sql_type = diesel::sql_types::Bool)]
    pub wake_requested: bool,
    /// Worker session this activity belongs to (issue #606). `None` for an
    /// ordinary activity dispatch.
    #[serde(default)]
    pub session_id: Option<Uuid>,
    /// Consecutive claims by workers with no handler registered for this task's
    /// type (issue #804).
    ///
    /// Incremented each time a worker with no handler for the workflow/activity
    /// type releases this task back to `PENDING` for a capable peer. Every path
    /// that proves the claiming worker *was* capable resets it to `0`. So it
    /// measures **consecutive** capability misses.
    /// At `WorkerConfig::capability_miss_max_redeliveries` the task escalates to
    /// the existing terminal-failure path with a `no_capable_worker:` reason.
    ///
    /// Deliberately distinct from `attempt` (retry budget) and `crash_strikes`
    /// (poison-pill quarantine): a clean "handler not registered" miss must
    /// consume neither.
    #[serde(default)]
    pub capability_misses: i32,
    /// Distinct worker ids that have missed this task (issue #804).
    ///
    /// The redelivery budget is consumed **per distinct worker**. A repeat miss
    /// by a worker already in this set still backs off and still increments
    /// `capability_misses`, but does not consume budget. The released task is
    /// eligible to every worker again, and the claim query has no capability
    /// filter. Without this set, one incapable worker could win the claim race
    /// `N + 1` times in a row. It would then terminally fail a run while a
    /// capable peer is live.
    ///
    /// Cleared by exactly the paths that reset `capability_misses`, so the two
    /// stay consistent. Bounded in practice by the budget + 1, since exceeding
    /// it escalates.
    #[serde(default)]
    pub capability_miss_workers: Vec<String>,

    /// Which handler the two counters above are evidence about, as
    /// `{kind}:{name}` (issue #804).
    ///
    /// The counters describe **one frontier**: the position the workflow is
    /// stuck at. That gives the single handler a claiming worker must register
    /// to move it. Without this, evidence survived a frontier change that no
    /// reset covered. `prepare_workflow_task_with_cache` ingests due timers and
    /// pending signals *before* the persist-time capability gate. A signal that
    /// arrives while the task bounces on missing handler X can move the replay
    /// onto a branch needing Y. There is no park and no inline progress. X's
    /// missers stay on the row, counted as evidence about Y.
    ///
    /// The decision and the release both treat a mismatch as a **fresh**
    /// frontier. The read zeroes the counters, and the release resets them to
    /// this one miss. `None` reads as a mismatch, which is the safe direction.
    ///
    /// Deliberately **not** cleared by the paths that zero the counters. With
    /// the counts already `0` a stale key is inert. A match increments
    /// `0 -> 1` and a mismatch resets to `1`, the same row either way.
    #[serde(default)]
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub capability_miss_handler: Option<String>,
    /// The `fires_at` of the durable timer this row is armed for (issue
    /// #1402). Set only by `queue::reschedule_task`. Survives a later
    /// `scheduled_at` drift with the same wake reason. `NULL` when no timer
    /// owns this row, or once a different wake reason repends it.
    #[serde(default)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub timer_fires_at: Option<jiff::Timestamp>,
    /// The `attempt` whose activity handler started (issue #1809). Written
    /// with `ActivityStarted`. Equal to `attempt` only after the current
    /// claim started its handler. `NULL` when no attempt started.
    #[serde(default)]
    pub handler_started_attempt: Option<i32>,
    /// One entry per claim that the timeout enforcer timed out after its
    /// handler started, newest last (issue #1809). An entry names the claim
    /// by `attempt` and `started_at` (see `queue::timed_out_claim_key`). The
    /// worker that held a claim takes its own entry out of here. `NULL`
    /// until a claim times out.
    #[serde(default)]
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Array<diesel::sql_types::Nullable<diesel::sql_types::Text>>>)]
    pub timed_out_claims: Option<Vec<Option<String>>>,
    /// When the handler of `handler_started_attempt` started (issue #1809).
    /// A timeout enforcer measures the attempt duration from it.
    #[serde(default)]
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub handler_started_at: Option<jiff::Timestamp>,
    /// `true` on the first workflow task of a freshly admitted run (issue
    /// #1824). See [`crate::queue::CLAIM_ORDER_DUE_SQL`].
    #[serde(default)]
    #[diesel(sql_type = diesel::sql_types::Bool)]
    pub new_start: bool,
    /// The fairness key of the task (issue #1976). `None` is the default
    /// key. See [`crate::queue_fairness::FairClock`].
    #[serde(default)]
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub fairness_key: Option<String>,
}

/// Insert struct for enqueuing a new task.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct NewTaskQueueItem<'a> {
    pub id: Uuid,
    pub queue_name: &'a str,
    pub task_type: &'a str,
    pub workflow_exec_id: Option<Uuid>,
    pub activity_name: Option<&'a str>,
    pub activity_id: Option<Uuid>,
    pub input: SharedJson,
    pub priority: i32,
    pub max_attempts: i32,
    pub scheduled_at: jiff::Timestamp,
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub heartbeat_timeout: Option<jiff::SignedDuration>,
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub start_to_close: Option<jiff::SignedDuration>,
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub schedule_to_start: Option<jiff::SignedDuration>,
    pub retry_policy: Option<serde_json::Value>,
    pub heartbeat_details: Option<serde_json::Value>,
    pub sticky_worker_id: Option<&'a str>,
    pub sticky_until: Option<jiff::Timestamp>,
    #[serde(default, with = "crate::time::serde_secs_nanos::option")]
    pub sticky_timeout: Option<jiff::SignedDuration>,
    pub trace_context: Option<serde_json::Value>,
    pub concurrency_key: Option<&'a str>,
    pub concurrency_cap: Option<i32>,
    /// Build ID required to claim this task. `None` = any worker may claim.
    pub required_build_id: Option<&'a str>,
    /// Optional rate limit key to throttle execution throughput.
    pub rate_limit_key: Option<&'a str>,
    /// Absolute UTC deadline for the total activity lifetime (issue #378).
    /// NULL = no total deadline enforced.
    pub schedule_to_close_at: Option<jiff::Timestamp>,
    /// Structured capability requirements JSONB payload (issue #382).
    pub required_capabilities: Option<serde_json::Value>,
    /// Ambient context headers propagated from the parent workflow (issue #481).
    pub context_headers: Option<serde_json::Value>,
    /// Worker session this activity belongs to (issue #606). `None` for an
    /// ordinary activity dispatch.
    pub session_id: Option<Uuid>,
    /// `true` on the first workflow task of a freshly admitted run (issue
    /// #1824).
    pub new_start: bool,
    /// The fairness key of the task (issue #1976).
    pub fairness_key: Option<&'a str>,
    /// The decision partition of a workflow task (issue #2252). `None` for
    /// an activity, or when the writer does not know the workflow id.
    pub decision_partition: Option<i16>,
}

crate::split_queryable!(
    TaskQueueItem,
    core harvest_task_queue {
        id: Uuid,
        queue_name: String,
        task_type: String,
        workflow_exec_id: Option<Uuid>,
        activity_name: Option<String>,
        activity_id: Option<Uuid>,
        input: serde_json::Value,
        state: String,
        priority: i32,
        worker_id: Option<String>,
        attempt: i32,
        max_attempts: i32,
        scheduled_at: jiff::Timestamp as crate::time::sql::SqlTimestamp,
        started_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        completed_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        last_heartbeat_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        heartbeat_details: Option<serde_json::Value>,
        output: Option<serde_json::Value>,
        error: Option<String>,
        sticky_worker_id: Option<String>,
        sticky_until: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        sticky_timeout: Option<jiff::SignedDuration> as crate::time::sql::NullablePgDuration,
        concurrency_key: Option<String>,
        crash_strikes: i32,
        schedule_to_close_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        context_headers: Option<serde_json::Value>,
        created_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        session_id: Option<Uuid>,
        capability_misses: i32,
        capability_miss_workers: Vec<String>,
        timer_fires_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        handler_started_attempt: Option<i32>,
    },
    ext harvest_task_queue_ext {
        heartbeat_timeout: Option<jiff::SignedDuration> as crate::time::sql::NullablePgDuration,
        start_to_close: Option<jiff::SignedDuration> as crate::time::sql::NullablePgDuration,
        schedule_to_start: Option<jiff::SignedDuration> as crate::time::sql::NullablePgDuration,
        retry_policy: Option<serde_json::Value>,
        trace_context: Option<serde_json::Value>,
        concurrency_cap: Option<i32>,
        required_build_id: Option<String>,
        rate_limit_key: Option<String>,
        required_capabilities: Option<serde_json::Value>,
        wake_requested: bool,
        capability_miss_handler: Option<String>,
        timed_out_claims: Option<Vec<Option<String>>>,
        handler_started_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        new_start: bool,
        fairness_key: Option<String>,
    }
);

crate::split_insertable!(
    mod new_task_queue_item_insert,
    NewTaskQueueItem<'a>,
    core harvest_task_queue {
        id: Uuid,
        queue_name: &'a str,
        task_type: &'a str,
        workflow_exec_id: Option<Uuid>,
        activity_name: Option<&'a str>,
        activity_id: Option<Uuid>,
        input: SharedJson,
        priority: i32,
        max_attempts: i32,
        scheduled_at: jiff::Timestamp as crate::time::sql::SqlTimestamp,
        heartbeat_details: Option<serde_json::Value>,
        sticky_worker_id: Option<&'a str>,
        sticky_until: Option<jiff::Timestamp> as crate::time::sql::SqlTimestamp,
        sticky_timeout: Option<jiff::SignedDuration> as crate::time::sql::PgDuration,
        concurrency_key: Option<&'a str>,
        schedule_to_close_at: Option<jiff::Timestamp> as crate::time::sql::SqlTimestamp,
        context_headers: Option<serde_json::Value>,
        session_id: Option<Uuid>,
    },
    ext harvest_task_queue_ext {
        heartbeat_timeout: Option<jiff::SignedDuration> as crate::time::sql::PgDuration,
        start_to_close: Option<jiff::SignedDuration> as crate::time::sql::PgDuration,
        schedule_to_start: Option<jiff::SignedDuration> as crate::time::sql::PgDuration,
        retry_policy: Option<serde_json::Value>,
        trace_context: Option<serde_json::Value>,
        concurrency_cap: Option<i32>,
        required_build_id: Option<&'a str>,
        rate_limit_key: Option<&'a str>,
        required_capabilities: Option<serde_json::Value>,
        new_start: bool,
        fairness_key: Option<&'a str>,
        decision_partition: Option<i16>,
    },
);

/// Database representation of a rate limit bucket.
#[derive(
    Debug,
    Clone,
    Queryable,
    Selectable,
    Identifiable,
    Insertable,
    AsChangeset,
    serde::Serialize,
    serde::Deserialize,
)]
#[diesel(table_name = harvest_rate_limit_buckets)]
#[diesel(primary_key(key))]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct RateLimitBucket {
    pub key: String,
    pub refill_rate: f64,
    pub burst: f64,
    pub tokens: f64,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp, deserialize_as = crate::time::sql::SqlTimestamp)]
    pub last_refilled_at: jiff::Timestamp,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp, deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp, deserialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
    /// TTL'd operator override refill rate (issue #945); `None` when no
    /// override refill rate has been declared (an override may set only
    /// `override_burst`).
    pub override_refill_rate: Option<f64>,
    /// TTL'd operator override burst (issue #945); `None` when no override
    /// burst has been declared.
    pub override_burst: Option<f64>,
    /// The override is active (and `override_refill_rate`/`override_burst`
    /// take precedence, per-field, over the declared baseline) while this is
    /// set and in the future (issue #945).
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp, deserialize_as = crate::time::sql::NullableTimestamp)]
    pub override_expires_at: Option<jiff::Timestamp>,
    /// When `queue::ensure_rate_limit_bucket` last (re-)registered this bucket
    /// (issue #1127). Part of the idle-bucket GC's idleness clock; `None` on a
    /// row that has not been registered since the upgrade.
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp, deserialize_as = crate::time::sql::NullableTimestamp)]
    pub last_registered_at: Option<jiff::Timestamp>,
    /// When an operator last wrote this bucket's permanent baseline through
    /// `POST /admin/rate-limits/{key}` (issue #332). Non-`None` makes the row
    /// **exempt** from the idle-bucket GC (issue #1127), so this is also the
    /// answer to "why is this bucket never collected?".
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp, deserialize_as = crate::time::sql::NullableTimestamp)]
    pub baseline_set_at: Option<jiff::Timestamp>,
}

/// Insert struct for a rate limit bucket.
#[derive(Debug, Insertable, AsChangeset, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_rate_limit_buckets)]
pub struct NewRateLimitBucket<'a> {
    pub key: &'a str,
    pub refill_rate: f64,
    pub burst: f64,
    pub tokens: f64,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub last_refilled_at: jiff::Timestamp,
}

// ── Schedule ──────────────────────────────────────────────────────────────────

/// A DAG or workflow schedule configuration.
#[derive(Debug, Clone, Identifiable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_schedules)]
pub struct HarvestSchedule {
    pub id: Uuid,
    /// Set for DAG schedules, NULL for workflow-only schedules.
    pub dag_name: Option<String>,
    pub schedule_expr: Option<String>,
    pub timezone: String,
    pub catchup: bool,
    pub max_active_runs: i32,
    pub is_paused: bool,
    pub last_run_at: Option<jiff::Timestamp>,
    pub next_run_at: Option<jiff::Timestamp>,
    pub created_at: jiff::Timestamp,
    pub updated_at: jiff::Timestamp,
    /// Set for workflow-only schedules, NULL for DAG schedules.
    pub workflow_name: Option<String>,
    /// Input JSON passed to each scheduled workflow run.
    pub workflow_input: Option<serde_json::Value>,
    /// Task queue for workflow dispatches. NULL for DAG schedule rows.
    pub queue_name: Option<String>,
    /// When the schedule was paused. NULL when the schedule is active.
    pub paused_at: Option<jiff::Timestamp>,
    /// Actor identity that issued the most recent pause. NULL when active.
    pub paused_by: Option<String>,
    /// Free-text reason recorded with the most recent pause. NULL when active or no reason given.
    pub pause_reason: Option<String>,
    /// Maximum jitter window in seconds. 0 = no jitter. The column defaults to 0;
    /// `default_schedule_jitter` sets the value a registration writes.
    pub jitter_secs: i64,
    /// Overlap policy variant stored as a `snake_case` string (issue #241).
    pub overlap_policy: String,
    /// Durable buffered fire times for `BufferOne`/`BufferAll` (issue #241).
    pub buffered_runs: serde_json::Value,
    /// Maximum buffered slots under `BufferAll` (issue #241). Default 100.
    pub buffer_all_max: i32,
    /// Optional named calendar for this schedule (issue #337). NULL = no filtering.
    pub calendar_name: Option<String>,
    /// What to do when the fire date is calendar-excluded (issue #337).
    pub skip_policy: String,
    /// Token set by the replica that atomically claimed this slot for firing (issue #350).
    /// NULL = no claim held. Cleared when `next_run_at` is advanced after a successful fire.
    pub fire_claim_token: Option<Uuid>,
    /// UTC expiry for the current claim (issue #350). When past, any replica may re-claim
    /// (crash-recovery path). NULL when `fire_claim_token` is NULL.
    pub fire_claimed_until: Option<jiff::Timestamp>,
    /// Auto-pause threshold (issue #360). NULL = auto-pause disabled.
    pub consecutive_failure_limit: Option<i32>,
    /// Running count of consecutive schedule-triggered execution failures (issue #360).
    pub consecutive_failure_count: i32,
    /// Set to the timestamp when the schedule was auto-paused (issue #360). NULL = not auto-paused.
    pub auto_paused_at: Option<jiff::Timestamp>,
    /// Absolute UTC cutoff for this schedule (issue #478). NULL = no cutoff.
    pub end_at: Option<jiff::Timestamp>,
    /// Total run budget (issue #478). NULL = unlimited.
    pub max_runs: Option<i32>,
    /// Count of executions actually started by this schedule (issue #478).
    pub runs_started: i32,
    /// Set when the schedule transitions to the exhausted state (issue #478). NULL = still active.
    pub exhausted_at: Option<jiff::Timestamp>,
    /// Machine-readable reason for exhaustion: `"end_at_reached"` or `"max_runs_exhausted"` (issue #478).
    pub exhausted_reason: Option<String>,
    /// Catchup policy discriminator for missed fire slots (issue #484).
    /// One of `"skip_all"`, `"most_recent"`, `"window"`, `"unbounded"`. NULL = legacy bool fallback.
    pub catchup_policy: Option<String>,
    /// Window duration in seconds for the `"window"` catchup policy (issue #484). NULL = unused.
    pub catchup_window_secs: Option<i64>,
    /// Number of missed slots dropped on the most recent recovery tick (issue #484).
    pub last_catchup_dropped: i32,
    /// Timestamp of the most recent recovery tick that produced drops (issue #484). NULL = none yet.
    pub last_catchup_at: Option<jiff::Timestamp>,
    /// Default retry policy for runs started by this schedule (issue #523). NULL = no retry.
    pub retry_policy: Option<serde_json::Value>,
}

/// Insert struct for registering a new schedule (DAG or workflow).
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct NewHarvestSchedule<'a> {
    pub id: Uuid,
    /// Set for DAG schedules, None for workflow-only schedules.
    pub dag_name: Option<&'a str>,
    pub schedule_expr: Option<&'a str>,
    pub timezone: &'a str,
    pub catchup: bool,
    pub max_active_runs: i32,
    pub is_paused: bool,
    /// Set for workflow-only schedules, None for DAG schedules.
    pub workflow_name: Option<&'a str>,
    pub workflow_input: Option<serde_json::Value>,
    /// Task queue for workflow dispatches. None for DAG schedule rows.
    pub queue_name: Option<&'a str>,
    /// Maximum jitter window in seconds. 0 = no jitter.
    pub jitter_secs: i64,
    /// Overlap policy for this schedule (issue #241).
    pub overlap_policy: &'a str,
    /// Durable buffered fire times JSON array (issue #241).
    pub buffered_runs: serde_json::Value,
    /// Maximum buffered slots under `BufferAll` (issue #241).
    pub buffer_all_max: i32,
    /// Optional named calendar for this schedule (issue #337).
    pub calendar_name: Option<&'a str>,
    /// What to do when the fire date is calendar-excluded (issue #337).
    pub skip_policy: &'a str,
}

crate::split_queryable!(
    HarvestSchedule,
    core harvest_schedules {
        id: Uuid,
        dag_name: Option<String>,
        schedule_expr: Option<String>,
        timezone: String,
        catchup: bool,
        max_active_runs: i32,
        is_paused: bool,
        next_run_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        created_at: jiff::Timestamp as crate::time::sql::SqlTimestamp,
        updated_at: jiff::Timestamp as crate::time::sql::SqlTimestamp,
        workflow_name: Option<String>,
        queue_name: Option<String>,
        paused_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        paused_by: Option<String>,
        pause_reason: Option<String>,
        jitter_secs: i64,
        overlap_policy: String,
        buffered_runs: serde_json::Value,
        buffer_all_max: i32,
        calendar_name: Option<String>,
        skip_policy: String,
        fire_claim_token: Option<Uuid>,
        fire_claimed_until: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        consecutive_failure_limit: Option<i32>,
        consecutive_failure_count: i32,
        auto_paused_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        end_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        max_runs: Option<i32>,
        runs_started: i32,
        exhausted_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        exhausted_reason: Option<String>,
        last_catchup_dropped: i32,
    },
    ext harvest_schedules_ext {
        last_run_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        workflow_input: Option<serde_json::Value>,
        catchup_policy: Option<String>,
        catchup_window_secs: Option<i64>,
        last_catchup_at: Option<jiff::Timestamp> as crate::time::sql::NullableTimestamp,
        retry_policy: Option<serde_json::Value>,
    }
);

crate::split_insertable!(
    mod new_harvest_schedule_insert,
    NewHarvestSchedule<'a>,
    core harvest_schedules {
        id: Uuid,
        dag_name: Option<&'a str>,
        schedule_expr: Option<&'a str>,
        timezone: &'a str,
        catchup: bool,
        max_active_runs: i32,
        is_paused: bool,
        workflow_name: Option<&'a str>,
        queue_name: Option<&'a str>,
        jitter_secs: i64,
        overlap_policy: &'a str,
        buffered_runs: serde_json::Value,
        buffer_all_max: i32,
        calendar_name: Option<&'a str>,
        skip_policy: &'a str,
    },
    ext harvest_schedules_ext {
        workflow_input: Option<serde_json::Value>,
    },
);

// ── Signal ────────────────────────────────────────────────────────────────────

/// A pending signal queued for delivery to a workflow execution.
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_signals)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestSignal {
    pub id: Uuid,
    pub workflow_exec_id: Uuid,
    pub signal_name: String,
    pub payload: serde_json::Value,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub received_at: jiff::Timestamp,
    pub consumed: bool,
    pub idempotency_key: Option<String>,
}

/// Insert struct for queuing a new signal.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_signals)]
pub struct NewHarvestSignal<'a> {
    pub workflow_exec_id: Uuid,
    pub signal_name: &'a str,
    pub payload: serde_json::Value,
    pub idempotency_key: Option<&'a str>,
}

// ── Timer ─────────────────────────────────────────────────────────────────────

/// A durable timer registered by a workflow execution.
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_timers)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestTimer {
    pub id: Uuid,
    pub workflow_exec_id: Uuid,
    pub timer_id: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub fires_at: jiff::Timestamp,
    pub fired: bool,
}

/// Insert struct for registering a new timer.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_timers)]
pub struct NewHarvestTimer<'a> {
    pub workflow_exec_id: Uuid,
    pub timer_id: &'a str,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub fires_at: jiff::Timestamp,
}

// ── DeadLetter ────────────────────────────────────────────────────────────────

/// A task that exhausted all retry attempts and was moved to the dead-letter queue.
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_dead_letters)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DeadLetter {
    pub id: Uuid,
    pub original_task_id: Uuid,
    pub queue_name: String,
    pub task_type: String,
    pub workflow_exec_id: Option<Uuid>,
    pub activity_name: Option<String>,
    pub input: serde_json::Value,
    pub error: String,
    pub attempts: i32,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub failed_at: jiff::Timestamp,
    pub owner: Option<String>,
    pub severity: Option<String>,
    /// Denormalized workflow type name (issue #946), mirroring the
    /// owner/severity precedent so quota accounting never depends on the
    /// originating execution row still existing.
    pub workflow_name: Option<String>,
    /// Denormalized resolved quota key (issue #946). `None` when the
    /// originating workflow type had no declared `QuotaPolicy`.
    pub quota_key: Option<String>,
}

/// Insert struct for moving a failed task to the dead-letter queue.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_dead_letters)]
pub struct NewDeadLetter<'a> {
    pub original_task_id: Uuid,
    pub queue_name: &'a str,
    pub task_type: &'a str,
    pub workflow_exec_id: Option<Uuid>,
    pub activity_name: Option<&'a str>,
    pub input: serde_json::Value,
    pub error: &'a str,
    pub attempts: i32,
    pub owner: Option<&'a str>,
    pub severity: Option<&'a str>,
    /// Denormalized workflow type name (issue #946).
    pub workflow_name: Option<&'a str>,
    /// Denormalized resolved quota key (issue #946). `None` when the
    /// originating workflow type had no declared `QuotaPolicy`.
    pub quota_key: Option<&'a str>,
}

// ── ExternalTask ──────────────────────────────────────────────────────────────

/// A pending or resolved external activity task, keyed by its opaque token.
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_external_tasks)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct ExternalTask {
    pub id: Uuid,
    pub token: Uuid,
    pub workflow_exec_id: Uuid,
    pub activity_id: Uuid,
    pub name: String,
    pub queue: String,
    pub state: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub schedule_to_close_at: jiff::Timestamp,
    pub schedule_to_close_secs: i64,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
}

/// Insert struct for registering a new external activity task.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_external_tasks)]
pub struct NewExternalTask<'a> {
    pub token: Uuid,
    pub workflow_exec_id: Uuid,
    pub activity_id: Uuid,
    pub name: &'a str,
    pub queue: &'a str,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub schedule_to_close_at: jiff::Timestamp,
    pub schedule_to_close_secs: i64,
}

// ── HarvestWorker ─────────────────────────────────────────────────────────────

/// A live or recently-stopped worker process registered in the fleet table.
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_workers)]
#[diesel(primary_key(worker_id))]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestWorker {
    pub worker_id: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub started_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub last_heartbeat_at: jiff::Timestamp,
    /// JSON array of queue names polled by this worker.
    pub queues: serde_json::Value,
    /// JSON array of `ShardId` integers assigned to this worker.
    pub shard_assignments: serde_json::Value,
    /// `max_concurrent_workflows + max_concurrent_activities`.
    pub max_concurrency: i32,
    /// Currently executing tasks (refreshed on every heartbeat).
    pub in_flight_count: i32,
    pub host: String,
    pub version: Option<String>,
    /// Lifecycle status: `Active`, `Draining`, or `Stopped`.
    pub status: String,
    /// When set, the deadline by which this worker must have finished draining.
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub drain_deadline_at: Option<jiff::Timestamp>,
    /// Immutable build identifier advertised by this worker (issue #171).
    pub build_id: String,
    /// Optional human-readable deployment name (issue #171).
    pub deployment_name: Option<String>,
    /// Capability labels for hardware-aware and regional routing (issue #382).
    pub labels: serde_json::Value,
    /// Advertised worker-session capacity (issue #606). `0` = sessions
    /// disabled on this worker (the default).
    pub max_concurrent_sessions: i32,
    /// Sessions currently `ACTIVE` on this worker (issue #606).
    pub in_use_sessions: i32,
}

/// Insert struct for registering a new worker process.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_workers)]
pub struct NewHarvestWorker<'a> {
    pub worker_id: &'a str,
    pub queues: serde_json::Value,
    pub shard_assignments: serde_json::Value,
    pub max_concurrency: i32,
    pub host: &'a str,
    pub version: Option<&'a str>,
    /// Build ID advertised by this worker (empty string = unset; claims no pinned task).
    pub build_id: &'a str,
    /// Optional deployment name for operator observability.
    pub deployment_name: Option<&'a str>,
    /// Capability labels for hardware-aware and regional routing (issue #382).
    pub labels: serde_json::Value,
    /// Advertised worker-session capacity (issue #606). `0` = sessions
    /// disabled on this worker (the default).
    pub max_concurrent_sessions: i32,
}

// ── BatchJob ──────────────────────────────────────────────────────────────────

/// A submitted batch operation row from `harvest_batch_jobs` (issue #102).
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_batch_jobs)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct BatchJob {
    pub id: Uuid,
    pub action: String,
    pub filter: serde_json::Value,
    pub signal_name: Option<String>,
    pub signal_payload: Option<serde_json::Value>,
    pub status: String,
    pub total: i64,
    pub completed: i64,
    pub failed: i64,
    pub errors: serde_json::Value,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub started_at: Option<jiff::Timestamp>,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub completed_at: Option<jiff::Timestamp>,
    pub idempotency_key: Option<String>,
    pub created_by: Option<String>,
    pub processed_ids: serde_json::Value,
}

/// Insert struct for submitting a new batch job.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_batch_jobs)]
pub struct NewBatchJob<'a> {
    pub id: Uuid,
    pub action: &'a str,
    pub filter: serde_json::Value,
    pub signal_name: Option<&'a str>,
    pub signal_payload: Option<serde_json::Value>,
    pub status: &'a str,
    pub idempotency_key: Option<&'a str>,
    pub created_by: Option<&'a str>,
}

// ── AuditRecord ───────────────────────────────────────────────────────────────

/// A single management API audit record (issue #158).
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_audit_log)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct AuditRecord {
    pub id: Uuid,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub occurred_at: jiff::Timestamp,
    pub actor: String,
    pub operation: String,
    pub target_type: String,
    pub target_id: Option<String>,
    pub route_or_command: String,
    pub request_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub status: String,
    pub error_summary: Option<String>,
    pub shard_id: Option<i32>,
    pub source: String,
}

/// Insert struct for recording a new audit event.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_audit_log)]
pub struct NewAuditRecord<'a> {
    pub actor: &'a str,
    pub operation: &'a str,
    pub target_type: &'a str,
    pub target_id: Option<&'a str>,
    pub route_or_command: &'a str,
    pub request_id: Option<&'a str>,
    pub idempotency_key: Option<&'a str>,
    pub status: &'a str,
    pub error_summary: Option<&'a str>,
    pub shard_id: Option<i32>,
    pub source: &'a str,
}

// ── Audit export (issue #953) ─────────────────────────────────────────────────

/// One audit row as read by the exporter.
///
/// A separate struct from [`AuditRecord`] deliberately. `AuditRecord` is the
/// shape the management API serializes for `GET /audit`. It must not grow an
/// internal bookkeeping column just because the exporter needs it.
#[derive(Debug, Clone, Queryable, Selectable)]
#[diesel(table_name = harvest_audit_log)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct AuditExportRow {
    pub id: Uuid,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub occurred_at: jiff::Timestamp,
    pub actor: String,
    pub operation: String,
    pub target_type: String,
    pub target_id: Option<String>,
    pub route_or_command: String,
    pub request_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub status: String,
    pub error_summary: Option<String>,
    pub shard_id: Option<i32>,
    pub source: String,
    pub export_seq: Option<i64>,
    /// Audit-chain link of the previous row (issue #1838).
    pub chain_prev: Option<Vec<u8>>,
    /// Newest `occurred_at` chained before this row (issue #1838).
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub chain_newest_before: Option<jiff::Timestamp>,
    /// Audit-chain link of this row (issue #1838).
    pub chain_hash: Option<Vec<u8>>,
    /// The shard whose exporter made the links (issue #1838).
    pub chain_shard: Option<i32>,
}

/// The per-shard audit-export delivery cursor (issue #953).
#[derive(Debug, Clone, Queryable, Selectable, Identifiable)]
#[diesel(table_name = harvest_audit_export_cursor)]
#[diesel(primary_key(shard_id))]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct AuditExportCursor {
    pub shard_id: i32,
    pub last_assigned_seq: i64,
    pub last_acked_seq: i64,
    pub claim_epoch: i64,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub lease_until: Option<jiff::Timestamp>,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub next_attempt_at: jiff::Timestamp,
    pub consecutive_failures: i32,
    pub last_status: Option<i32>,
    pub last_error: Option<String>,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub last_delivered_at: Option<jiff::Timestamp>,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
    /// Set when an operator retired audit export for this shard. The row is
    /// kept rather than deleted, so `last_assigned_seq` outlives the audit rows
    /// themselves. A retired cursor is inert: retention ignores it and a
    /// redrive refuses it.
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub retired_at: Option<jiff::Timestamp>,
    /// Newest audit-chain link on this shard (issue #1838).
    pub chain_head: Option<Vec<u8>>,
    /// First chained `export_seq` on this shard (issue #1838).
    pub chain_start_seq: Option<i64>,
    /// `export_seq` of the newest chained row (issue #1838).
    pub chain_head_seq: Option<i64>,
    /// Newest `occurred_at` of the chain, through the head (issue #1838).
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub chain_newest_at: Option<jiff::Timestamp>,
    /// Keyed MAC over the checkpoint columns (issue #1838).
    pub chain_mac: Option<Vec<u8>>,
}

// ── ApiToken ──────────────────────────────────────────────────────────────────

/// A single scoped API token for the management API (issue #942).
///
/// **Never serialized as an API response.** This struct holds `token_hash`; the
/// management API responds with the metadata-only `TokenView` DTO
/// (`autumn-harvest-plugin`), which structurally cannot hold the hash or the
/// plaintext secret. `Debug` is derived but the hash is a non-reversible
/// SHA-256, not the secret.
#[derive(Debug, Clone, Queryable, Selectable, Identifiable)]
#[diesel(table_name = harvest_api_tokens)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct ApiToken {
    pub id: Uuid,
    pub name: String,
    pub token_hash: String,
    pub scope: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub expires_at: Option<jiff::Timestamp>,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub last_used_at: Option<jiff::Timestamp>,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub revoked_at: Option<jiff::Timestamp>,
    pub created_by: String,
    /// Tenant claim of the token (issue #1977). `None` means not
    /// tenant-bound.
    pub tenant: Option<String>,
}

/// Insert struct for minting a new API token (issue #942).
///
/// A manual `Debug` impl redacts `token_hash` so a mint site logging this
/// struct cannot leak the lookup key.
#[derive(Insertable)]
#[diesel(table_name = harvest_api_tokens)]
pub struct NewApiToken<'a> {
    pub name: &'a str,
    pub token_hash: &'a str,
    pub scope: &'a str,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    pub expires_at: Option<jiff::Timestamp>,
    pub created_by: &'a str,
    /// Tenant claim of the token (issue #1977). `None` means not
    /// tenant-bound.
    pub tenant: Option<&'a str>,
}

impl std::fmt::Debug for NewApiToken<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NewApiToken")
            .field("name", &self.name)
            .field("token_hash", &"<redacted>")
            .field("scope", &self.scope)
            .field("expires_at", &self.expires_at)
            .field("created_by", &self.created_by)
            .field("tenant", &self.tenant)
            .finish()
    }
}

// ── BuildPolicy ───────────────────────────────────────────────────────────────

/// Active build policy for a task queue (issue #171).
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_build_policies)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestBuildPolicy {
    pub id: Uuid,
    pub queue_name: String,
    pub build_id: String,
    pub deployment_name: Option<String>,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
    /// Ramp target build (issue #604). `None` = no ramp configured.
    pub target_build_id: Option<String>,
    /// Ramp percentage 0..=100 (issue #604). `None` = no ramp configured.
    pub ramp_percent: Option<i32>,
    /// One operator ramp's identity, the same on every shard pool (issue
    /// #1814). `None` = no ramp, or a ramp set before the column existed.
    pub ramp_id: Option<Uuid>,
    /// The ramp guard's abort markers on this pool, newest first (issue
    /// #1814). Each is `{"id": ramp_id, "base": build_id}`.
    pub ramp_aborted: serde_json::Value,
}

/// Insert struct for a new build policy.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_build_policies)]
pub struct NewHarvestBuildPolicy<'a> {
    pub id: Uuid,
    pub queue_name: &'a str,
    pub build_id: &'a str,
    pub deployment_name: Option<&'a str>,
}

// ── BuildCompatEntry ──────────────────────────────────────────────────────────

/// A build compatibility declaration (issue #171).
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_build_compat)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestBuildCompat {
    pub id: Uuid,
    pub build_id: String,
    pub compatible_with: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub declared_at: jiff::Timestamp,
}

/// Insert struct for a new compatibility declaration.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_build_compat)]
pub struct NewHarvestBuildCompat<'a> {
    pub id: Uuid,
    pub build_id: &'a str,
    pub compatible_with: &'a str,
}

// ── BackfillLog ───────────────────────────────────────────────────────────────

/// One row in `harvest_backfill_log`: durable record of a single backfill request.
#[derive(Debug, Clone, Queryable, Selectable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_backfill_log)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct BackfillLogRow {
    pub id: Uuid,
    pub schedule_id: Uuid,
    pub actor: String,
    pub source: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub from_ts: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub to_ts: jiff::Timestamp,
    pub dry_run: bool,
    pub total: i32,
    pub dispatched: i32,
    pub skipped: i32,
    pub failed: i32,
    pub status: String,
    pub error_summary: Option<String>,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub started_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub completed_at: Option<jiff::Timestamp>,
}

/// Insert struct for a new backfill log entry.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_backfill_log)]
pub struct NewBackfillLogRow {
    pub id: Uuid,
    pub schedule_id: Uuid,
    pub actor: String,
    pub source: String,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub from_ts: jiff::Timestamp,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub to_ts: jiff::Timestamp,
    pub dry_run: bool,
    pub total: i32,
    pub dispatched: i32,
    pub skipped: i32,
    pub failed: i32,
    pub status: String,
    pub error_summary: Option<String>,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub started_at: jiff::Timestamp,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    pub completed_at: Option<jiff::Timestamp>,
}

// ── Schedule Decisions ────────────────────────────────────────────────────────

/// A queryable decision record for a scheduler tick (issue #325).
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_schedule_decisions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct ScheduleDecision {
    pub id: Uuid,
    pub schedule_id: Option<Uuid>,
    pub schedule_name: String,
    pub target_kind: String,
    pub decision: String,
    pub reason_code: String,
    pub detail: Option<serde_json::Value>,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub occurred_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub next_fire_at: jiff::Timestamp,
    pub shard_id: i16,
}

/// Insertable model for creating a schedule decision record.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_schedule_decisions)]
pub struct NewScheduleDecision {
    pub id: Uuid,
    pub schedule_id: Option<Uuid>,
    pub schedule_name: String,
    pub target_kind: String,
    pub decision: String,
    pub reason_code: String,
    pub detail: Option<serde_json::Value>,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub occurred_at: jiff::Timestamp,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub next_fire_at: jiff::Timestamp,
    pub shard_id: i16,
}

// ── Completion Triggers ────────────────────────────────────────────────────────

/// Queryable model representing a completion trigger.
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_completion_triggers)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct CompletionTriggerDb {
    pub id: Uuid,
    pub source_workflow_name: String,
    pub terminal_states: serde_json::Value,
    pub target_workflow_name: String,
    pub input_mapping: serde_json::Value,
    pub queue_name: Option<String>,
    pub is_static: bool,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
    /// Optional output guard AST (issue #810). NULL = unconditional.
    pub condition: Option<serde_json::Value>,
}

/// Insertable model for registering/creating a completion trigger.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_completion_triggers)]
pub struct NewCompletionTriggerDb {
    pub id: Uuid,
    pub source_workflow_name: String,
    pub terminal_states: serde_json::Value,
    pub target_workflow_name: String,
    pub input_mapping: serde_json::Value,
    pub queue_name: Option<String>,
    pub is_static: bool,
    /// Optional output guard AST (issue #810). NULL = unconditional.
    pub condition: Option<serde_json::Value>,
}

/// Queryable model representing a fired completion trigger event instance.
#[derive(Debug, Clone, Queryable, Selectable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_completion_trigger_fires)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct CompletionTriggerFireDb {
    pub source_exec_id: Uuid,
    pub trigger_id: Uuid,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub fired_at: jiff::Timestamp,
    /// NULL = fired; `condition_unmet` / `condition_invalid` =
    /// resolved-skipped by the output guard (issue #810).
    pub outcome: Option<String>,
    /// The target shard resolved at relay time (issue #1401). NULL on a
    /// resolved-skip row or a pre-migration row.
    pub target_shard: Option<i32>,
    /// The target workflow name resolved at relay time (issue #1401). NULL
    /// on a resolved-skip row or a pre-migration row.
    pub target_workflow_name: Option<String>,
}

/// Insertable model for registering a fired completion trigger.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_completion_trigger_fires)]
pub struct NewCompletionTriggerFireDb {
    pub source_exec_id: Uuid,
    pub trigger_id: Uuid,
    /// NULL = fired; Some(reason) = resolved-skipped (issue #810).
    pub outcome: Option<String>,
    /// The target shard resolved at relay time. `None` for a resolved-skip
    /// row, which never picks a target (issue #1401).
    pub target_shard: Option<i32>,
    /// `harvest_completion_triggers.target_workflow_name` at relay time,
    /// captured because that column can change after the fire (issue
    /// #1401). `None` for a resolved-skip row.
    pub target_workflow_name: Option<String>,
}

/// Queryable model representing a deferred completion trigger outbox task.
#[derive(Debug, Clone, Queryable, Selectable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_completion_trigger_outbox)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct CompletionTriggerOutboxDb {
    pub id: Uuid,
    pub source_exec_id: Uuid,
    pub trigger_id: Uuid,
    pub target_shard: i32,
    pub target_workflow_name: String,
    pub target_workflow_id: String,
    pub target_input: serde_json::Value,
    pub queue_name: Option<String>,
    pub concurrency_key: Option<String>,
    pub concurrency_limit: Option<i32>,
    pub priority: serde_json::Value,
    pub max_workflow_input_bytes: i64,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub next_attempt_at: Option<jiff::Timestamp>,
    /// Tenant of the source run (issue #1977). The target run gets it.
    pub tenant: Option<String>,
}

/// Insertable model for registering a deferred completion trigger outbox task.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_completion_trigger_outbox)]
pub struct NewCompletionTriggerOutboxDb {
    pub source_exec_id: Uuid,
    pub trigger_id: Uuid,
    pub target_shard: i32,
    pub target_workflow_name: String,
    pub target_workflow_id: String,
    pub target_input: serde_json::Value,
    pub queue_name: Option<String>,
    pub concurrency_key: Option<String>,
    pub concurrency_limit: Option<i32>,
    pub priority: serde_json::Value,
    pub max_workflow_input_bytes: i64,
    /// Tenant of the source run (issue #1977). The target run gets it.
    pub tenant: Option<String>,
}

// ── Cross-shard child workflows (issue #956) ─────────────────────────────────

/// One in-flight cross-shard child, as stored on the **parent's** shard.
///
/// See `harvest_cross_shard_children` in `schema.rs` and
/// [`crate::cross_shard_child`] for the lifecycle this row drives.
#[derive(Debug, Clone, Queryable, Selectable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_cross_shard_children)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct CrossShardChildRow {
    pub child_exec_id: Uuid,
    pub parent_exec_id: Uuid,
    pub target_shard: i32,
    pub status: String,
    pub cancel_requested: bool,
    /// `None` = awaited child; `Some(policy)` = detached child.
    pub parent_close_policy: Option<String>,
    pub workflow_name: String,
    /// A serialized `crate::cross_shard_child::CrossShardChildSpec`.
    pub child_spec: serde_json::Value,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    pub attempts: i32,
    pub last_error: Option<String>,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub last_attempt_at: Option<jiff::Timestamp>,
    /// The reason that the parent gave its cancel. `None` = the generic text.
    pub cancel_reason: Option<String>,
}

/// Insertable form of [`CrossShardChildRow`], written inside the parent's own
/// decision transaction so the row and the parent's `ChildWorkflowStarted`
/// event commit together or not at all.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_cross_shard_children)]
pub struct NewCrossShardChildRow {
    pub child_exec_id: Uuid,
    pub parent_exec_id: Uuid,
    pub target_shard: i32,
    pub status: String,
    pub parent_close_policy: Option<String>,
    pub workflow_name: String,
    pub child_spec: serde_json::Value,
}

// ── AdmissionGate ─────────────────────────────────────────────────────────────

/// A persisted admission gate row from `harvest_admission_gates` (issue #377).
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_admission_gates)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct AdmissionGateRow {
    pub id: Uuid,
    /// Scope kind discriminator: `"fleet"`, `"workflow_name"`, `"queue"`,
    /// `"shard_id"`, or `"owner"`.
    pub scope_kind: String,
    /// Scope value: `None` for `"fleet"`, the specific string for all others.
    pub scope_value: Option<String>,
    pub reason: String,
    pub message: Option<String>,
    pub created_by: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    /// `None` = no expiry; auto-ignored at/after this time.
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub expires_at: Option<jiff::Timestamp>,
    /// `None` = still active; set on lift.
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub lifted_at: Option<jiff::Timestamp>,
    pub lifted_by: Option<String>,
}

/// Insert struct for creating a new admission gate.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_admission_gates)]
pub struct NewAdmissionGateRow<'a> {
    pub id: Uuid,
    pub scope_kind: &'a str,
    pub scope_value: Option<&'a str>,
    pub reason: &'a str,
    pub message: Option<&'a str>,
    pub created_by: &'a str,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    pub expires_at: Option<jiff::Timestamp>,
}

// ── CompletionDelivery ───────────────────────────────────────────────────────

/// A durable completion-callback delivery row (issue #605).
///
/// One row per `(workflow_exec_id, callback_index)`, enqueued inside the
/// terminal transaction and drained by the `fire_due_completion_deliveries`
/// scanner.
#[derive(
    Debug, Clone, Queryable, Selectable, Identifiable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_completion_deliveries)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct CompletionDelivery {
    pub id: Uuid,
    pub workflow_exec_id: Uuid,
    pub shard_id: i32,
    pub callback_index: i32,
    pub workflow_name: String,
    pub workflow_id: String,
    pub target_url: String,
    pub event_filter: serde_json::Value,
    pub terminal_state: String,
    /// Frozen `CompletionEnvelope` JSON in the column form (issue #2043). The
    /// scanner decodes it, then signs and `POST`s the plain body on every
    /// attempt, including redeliveries.
    pub payload: serde_json::Value,
    /// `PENDING` | `INFLIGHT` | `DELIVERED` | `FAILED`.
    pub state: String,
    pub attempt: i32,
    pub max_attempts: i32,
    /// Frozen `RetryPolicy` JSON at enqueue time.
    pub retry_policy: serde_json::Value,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub next_attempt_at: jiff::Timestamp,
    pub last_status: Option<i32>,
    pub last_error: Option<String>,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub delivered_at: Option<jiff::Timestamp>,
}

/// Insert struct for enqueuing a new completion-callback delivery.
#[derive(Debug, Insertable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_completion_deliveries)]
pub struct NewCompletionDelivery<'a> {
    pub id: Uuid,
    pub workflow_exec_id: Uuid,
    pub shard_id: i32,
    pub callback_index: i32,
    pub workflow_name: &'a str,
    pub workflow_id: &'a str,
    pub target_url: &'a str,
    pub event_filter: serde_json::Value,
    pub terminal_state: &'a str,
    pub payload: serde_json::Value,
    pub max_attempts: i32,
    pub retry_policy: serde_json::Value,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub next_attempt_at: jiff::Timestamp,
}

/// Changeset applied by the scanner after claiming a batch of due rows.
///
/// It transitions `PENDING`/`INFLIGHT` -> `INFLIGHT`, bumps `attempt`, and
/// sets a short in-flight lease on `next_attempt_at`.
#[derive(Debug, AsChangeset)]
#[diesel(table_name = harvest_completion_deliveries)]
pub struct CompletionDeliveryClaim {
    pub state: String,
    pub attempt: i32,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub next_attempt_at: jiff::Timestamp,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
}

/// Changeset applied after a delivery attempt completes, recording the
/// outcome ([`crate::completion_callback::OutcomeAction`]).
#[derive(Debug, AsChangeset)]
#[diesel(table_name = harvest_completion_deliveries)]
pub struct CompletionDeliveryOutcomeUpdate {
    pub state: String,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub next_attempt_at: jiff::Timestamp,
    pub last_status: Option<i32>,
    pub last_error: Option<String>,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub updated_at: jiff::Timestamp,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    pub delivered_at: Option<jiff::Timestamp>,
}

// ── Worker sessions (issue #606) ───────────────────────────────────────────

/// A worker session row from `harvest_sessions`.
///
/// Derives `QueryableByName` (alongside the ORM-path `Queryable`) so the
/// broken-session scanner's raw `LEFT JOIN` candidate scan
/// ([`crate::sessions::broken_session_candidates_query`]) can load rows
/// directly, mirroring `TaskQueueItem`'s identical dual-path precedent.
#[derive(
    Debug,
    Clone,
    Queryable,
    QueryableByName,
    Selectable,
    Identifiable,
    serde::Serialize,
    serde::Deserialize,
)]
#[diesel(table_name = harvest_sessions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestSession {
    pub id: Uuid,
    pub workflow_exec_id: Uuid,
    pub host_worker_id: String,
    pub queue_name: String,
    /// `ACTIVE`, `BROKEN`, or `COMPLETED`.
    pub state: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub expires_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub broken_at: Option<jiff::Timestamp>,
    pub broken_reason: Option<String>,
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub completed_at: Option<jiff::Timestamp>,
}

/// Insert struct for a newly acquired worker session.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_sessions)]
pub struct NewHarvestSession<'a> {
    pub id: Uuid,
    pub workflow_exec_id: Uuid,
    pub host_worker_id: &'a str,
    pub queue_name: &'a str,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub expires_at: jiff::Timestamp,
}

/// Changeset for refreshing a session's lease (issue #606).
///
/// Applied after each member-activity completion so a long-running,
/// legitimate session is not reaped by the broken-session scanner's
/// lease-expiry check.
#[derive(Debug, AsChangeset)]
#[diesel(table_name = harvest_sessions)]
pub struct SessionLeaseRefresh {
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub expires_at: jiff::Timestamp,
}

/// Changeset applied by the broken-session scanner (issue #606).
#[derive(Debug, AsChangeset)]
#[diesel(table_name = harvest_sessions)]
pub struct SessionBrokenUpdate {
    pub state: String,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub broken_at: jiff::Timestamp,
    pub broken_reason: String,
}

/// Changeset applied by `Session::complete()`'s release activity.
#[derive(Debug, AsChangeset)]
#[diesel(table_name = harvest_sessions)]
pub struct SessionCompletedUpdate {
    pub state: String,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub completed_at: jiff::Timestamp,
}

// ── Execution summary (issue #752) ──────────────────────────────────────────────

/// A compact summary of a terminal execution demoted by the retention janitor
/// (issue #752), read from `harvest_execution_summaries`.
#[derive(
    Debug,
    Clone,
    Queryable,
    QueryableByName,
    Selectable,
    Identifiable,
    serde::Serialize,
    serde::Deserialize,
)]
#[diesel(table_name = harvest_execution_summaries)]
#[diesel(primary_key(execution_id))]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct ExecutionSummary {
    pub execution_id: Uuid,
    pub workflow_name: String,
    pub workflow_id: String,
    pub state: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub started_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub completed_at: jiff::Timestamp,
    pub duration_ms: Option<i64>,
    pub shard_id: i32,
    pub search_attrs: Option<serde_json::Value>,
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
    /// Parent execution UUID for a child-workflow summary, else `None`
    /// (issue #752). Links a demoted child to its parent for the #495 PII-erase
    /// cascade.
    pub parent_id: Option<Uuid>,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub summarized_at: jiff::Timestamp,
    /// The residence history carried over from the demoted execution row
    /// (issue #964). A cross-residence erasure can then still reach the sealed
    /// source copies after that row is collected. `None` for a run that never
    /// moved.
    pub migrated_from_shards: Option<serde_json::Value>,
}

/// Insert struct for a newly written execution summary (issue #752).
///
/// `summarized_at` is omitted so Postgres fills its `DEFAULT NOW()`.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_execution_summaries)]
pub struct NewExecutionSummary {
    pub execution_id: Uuid,
    pub workflow_name: String,
    pub workflow_id: String,
    pub state: String,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub started_at: jiff::Timestamp,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub completed_at: jiff::Timestamp,
    pub duration_ms: Option<i64>,
    pub shard_id: i32,
    pub search_attrs: Option<serde_json::Value>,
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
    /// Parent execution UUID when demoting a child workflow, else `None`
    /// (issue #752).
    pub parent_id: Option<Uuid>,
    /// The demoted execution's residence history (issue #964). A
    /// cross-residence erasure can then still reach the sealed source copies
    /// after the execution row is gone. `None` for a run that never moved.
    pub migrated_from_shards: Option<serde_json::Value>,
}

// ── WASM activity module storage (issue #965) ───────────────────────────────

/// A content-addressed WASM activity module row from `harvest_wasm_modules`
/// (issue #965).
///
/// Reads carry the full `wasm_bytes` blob. A caller that only needs the active
/// version should prefer the hash-only resolution helpers in
/// [`crate::wasm_store`], which do not load the bytes.
#[derive(
    Debug, Clone, Queryable, QueryableByName, Selectable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_wasm_modules)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestWasmModule {
    pub hash: String,
    pub activity_name: String,
    pub wasm_bytes: Vec<u8>,
    pub active: bool,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub published_at: jiff::Timestamp,
}

/// Insert struct for publishing a WASM activity module version (issue #965).
///
/// `published_at` is omitted so Postgres fills its `DEFAULT now()`.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_wasm_modules)]
pub struct NewHarvestWasmModule<'a> {
    pub hash: &'a str,
    pub activity_name: &'a str,
    pub wasm_bytes: &'a [u8],
    pub active: bool,
    /// Hex Ed25519 publisher signature (issue #1838). `None` = unsigned.
    pub signature: Option<&'a str>,
}

// ── Durable mutex locks (issue #691) ────────────────────────────────────────

/// A currently-held durable mutex lock row from `harvest_mutex_locks`
/// (issue #691).
///
/// Derives `QueryableByName` (alongside the ORM-path `Queryable`) so the
/// advisory-locked grant/release/reclaim/renewal helpers in
/// [`crate::mutex`] can load rows directly via raw `sql_query`, mirroring
/// `HarvestSession`'s dual-path precedent.
#[derive(
    Debug, Clone, Queryable, QueryableByName, Selectable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_mutex_locks)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestMutexLock {
    pub lock_key: String,
    pub holder_exec_id: Uuid,
    pub lock_seq: i64,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub acquired_at: jiff::Timestamp,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub lease_expires_at: jiff::Timestamp,
}

/// Insert struct for granting a durable mutex lock (issue #691).
///
/// `acquired_at` is omitted so Postgres fills its `DEFAULT NOW()`.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_mutex_locks)]
pub struct NewHarvestMutexLock {
    pub lock_key: String,
    pub holder_exec_id: Uuid,
    pub lock_seq: i64,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    pub lease_expires_at: jiff::Timestamp,
}

/// A FIFO waiter row from `harvest_mutex_waiters` (issue #691). The BIGSERIAL
/// `id` encodes request order; the smallest id for a key wins the next grant.
#[derive(
    Debug, Clone, Queryable, QueryableByName, Selectable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_mutex_waiters)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestMutexWaiter {
    pub id: i64,
    pub lock_key: String,
    pub waiter_exec_id: Uuid,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub requested_at: jiff::Timestamp,
}

/// Insert struct for enqueuing a durable mutex waiter (issue #691).
///
/// `id` (BIGSERIAL) and `requested_at` (`DEFAULT NOW()`) are omitted so
/// Postgres fills them.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_mutex_waiters)]
pub struct NewHarvestMutexWaiter {
    pub lock_key: String,
    pub waiter_exec_id: Uuid,
}

/// One durable workflow log line from `harvest_workflow_logs` (issue #790).
///
/// Observational only — never part of `harvest_events`, never replayed.
#[derive(
    Debug, Clone, Queryable, QueryableByName, Selectable, serde::Serialize, serde::Deserialize,
)]
#[diesel(table_name = harvest_workflow_logs)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestWorkflowLog {
    pub id: i64,
    pub workflow_exec_id: Uuid,
    pub seq: i64,
    pub level: String,
    pub message: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub occurred_at: jiff::Timestamp,
}

/// Insert struct for one durable workflow log line (issue #790).
///
/// `id` (BIGSERIAL) and `occurred_at` (`DEFAULT NOW()`) are omitted so Postgres
/// fills them. `seq` is supplied by the workflow context and is the
/// exactly-once dedup key against the partial unique index on
/// `(workflow_exec_id, seq)`.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_workflow_logs)]
pub struct NewHarvestWorkflowLog {
    pub workflow_exec_id: Uuid,
    pub seq: i64,
    pub level: String,
    pub message: String,
}

/// One stored durable output-stream chunk (issue #1974).
#[derive(Debug, Clone, Queryable, Selectable, serde::Serialize, serde::Deserialize)]
#[diesel(table_name = harvest_stream_chunks)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct HarvestStreamChunk {
    pub id: i64,
    pub workflow_exec_id: Uuid,
    pub stream_offset: i64,
    pub chunk: serde_json::Value,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub created_at: jiff::Timestamp,
}

/// Insert struct for one durable output-stream chunk (issue #1974).
///
/// Postgres fills `id` and `created_at`.
#[derive(Debug, Insertable)]
#[diesel(table_name = harvest_stream_chunks)]
pub struct NewHarvestStreamChunk<'a> {
    pub workflow_exec_id: Uuid,
    pub stream_offset: i64,
    pub chunk: &'a serde_json::Value,
}

#[cfg(test)]
mod effective_terminal_state_tests {
    use super::WorkflowExecution;

    /// A minimal row, defaulted to a live `RUNNING` execution untouched by
    /// shard rebalancing. Callers override only the fields their case needs.
    fn stub(state: &str) -> WorkflowExecution {
        WorkflowExecution {
            id: uuid::Uuid::new_v4(),
            workflow_name: "entity_flow".to_string(),
            workflow_id: "eff-terminal-state".to_string(),
            run_id: uuid::Uuid::new_v4(),
            shard_id: 0,
            state: state.to_string(),
            input: serde_json::json!({}),
            output: None,
            error: None,
            parent_id: None,
            sticky_worker_id: None,
            queue_name: "default".to_string(),
            started_at: jiff::Timestamp::now(),
            completed_at: None,
            execution_timeout: None,
            deadline_at: None,
            chain_execution_timeout: None,
            chain_deadline_at: None,
            memo: None,
            search_attrs: None,
            created_at: jiff::Timestamp::now(),
            assigned_build_id: None,
            parent_close_policy: None,
            owner: None,
            runbook_url: None,
            severity: None,
            paused_at: None,
            pause_reason: None,
            pause_actor: None,
            current_details: None,
            context_headers: None,
            sla: None,
            sla_deadline_at: None,
            sla_breached: false,
            sla_breached_at: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            retry_of_exec_id: None,
            origin: None,
            nd_blocked_at: None,
            nd_block_reason: None,
            nd_block_count: 0,
            completion_callbacks: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            legal_hold_set_at: None,
            legal_hold_until: None,
            legal_hold_reason: None,
            legal_hold_actor: None,
            start_source: None,
            start_source_ref: None,
            started_by: None,
            history_bloat_warned_at: None,
            triage_note: None,
            quota_key: None,
            migrated_to_shard: None,
            migrated_at: None,
            migrated_run_terminal_at: None,
            rebalance: super::RebalanceMarkers::default(),
            tenant: None,
        }
    }

    /// The API and older processes read a duration as `[seconds, nanoseconds]`,
    /// the `chrono` form. The jiff string form would break them.
    #[test]
    fn durations_keep_the_chrono_wire_form() {
        let mut row = stub("RUNNING");
        row.execution_timeout = Some(jiff::SignedDuration::from_hours(1));
        row.sla = None;
        let json = serde_json::to_value(&row).unwrap();
        assert_eq!(json["execution_timeout"], serde_json::json!([3600, 0]));
        assert_eq!(json["sla"], serde_json::Value::Null);
        let back: WorkflowExecution = serde_json::from_value(json).unwrap();
        assert_eq!(back.execution_timeout, row.execution_timeout);
    }

    #[test]
    fn a_non_migrated_row_reads_its_own_state_unchanged() {
        let row = stub("FAILED");
        assert_eq!(row.effective_terminal_state(), "FAILED");
    }

    #[test]
    fn an_unreconciled_migrated_seal_reads_as_migrated() {
        // Still live elsewhere; `migrated_run_terminal_state` is never set
        // until a reconciler observes the live copy terminal.
        let row = stub("MIGRATED");
        assert_eq!(row.effective_terminal_state(), "MIGRATED");
    }

    #[test]
    fn a_reconciled_seal_reads_the_live_copy_s_recorded_outcome() {
        let mut row = stub("MIGRATED");
        row.migrated_run_terminal_at = Some(jiff::Timestamp::now());
        row.rebalance.migrated_run_terminal_state = Some("FAILED".to_string());
        assert_eq!(
            row.effective_terminal_state(),
            "FAILED",
            "a failed live copy must read as FAILED, not the seal's own MIGRATED state"
        );
    }

    #[test]
    fn a_reconciled_seal_with_a_successful_outcome_still_reads_as_that_outcome() {
        let mut row = stub("MIGRATED");
        row.migrated_run_terminal_at = Some(jiff::Timestamp::now());
        row.rebalance.migrated_run_terminal_state = Some("COMPLETED".to_string());
        assert_eq!(row.effective_terminal_state(), "COMPLETED");
    }

    /// The embedded markers keep their JSON keys at the top level (issue #2492).
    #[test]
    fn the_rebalance_markers_serialize_flat_and_round_trip() {
        let mut row = stub("MIGRATED");
        let vacated_by = uuid::Uuid::new_v4();
        row.rebalance = super::RebalanceMarkers {
            migrated_from_shards: Some(serde_json::json!([2, 7])),
            migrated_run_terminal_state: Some("FAILED".to_string()),
            staging_vacated_state: Some("COMPLETED".to_string()),
            staging_vacated_by: Some(vacated_by),
        };
        let json = serde_json::to_value(&row).expect("serialize the row");
        assert!(json.get("rebalance").is_none(), "the group must not nest");
        assert_eq!(json["migrated_from_shards"], serde_json::json!([2, 7]));
        assert_eq!(json["migrated_run_terminal_state"], "FAILED");
        assert_eq!(json["staging_vacated_state"], "COMPLETED");
        assert_eq!(json["staging_vacated_by"], vacated_by.to_string());

        let back: super::WorkflowExecution =
            serde_json::from_value(json).expect("deserialize the row");
        assert_eq!(back.rebalance, row.rebalance);

        let empty = serde_json::to_value(stub("RUNNING")).expect("serialize");
        for key in crate::schema::harvest_workflow_executions_unmapped::COLUMNS {
            assert!(empty.get(key).is_none(), "`{key}` is skipped when None");
        }
    }

    #[test]
    fn a_reconciled_seal_with_no_recorded_outcome_falls_back_to_migrated() {
        // A seal reconciled before `migrated_run_terminal_state` existed
        // (or by a reconciler build that predates it): the fallback must
        // not panic or fabricate an outcome.
        let mut row = stub("MIGRATED");
        row.migrated_run_terminal_at = Some(jiff::Timestamp::now());
        assert_eq!(row.effective_terminal_state(), "MIGRATED");
    }
}
