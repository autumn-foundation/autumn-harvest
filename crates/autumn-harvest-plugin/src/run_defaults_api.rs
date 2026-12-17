//! `GET` and `PATCH /admin/workflow-types/{workflow_name}/run-defaults`
//! (issues #2387, #2406, #2407, #2408 and #2409).
//!
//! The routes read and change the operator override of one workflow type.
//! It holds the `sla`, the `execution_timeout`, the
//! `chain_execution_timeout`, the concurrency `limit` and the three quota
//! admission caps. A DAG uses its own name. A DAG declares no chain cap, so
//! the route refuses a chain cap for a DAG. The override lives on the default
//! shard. See [`autumn_harvest::run_defaults`] for the precedence and the
//! cache.
//!
//! Each change and its success audit row commit in one transaction. A
//! failed audit insert rolls the change back, and the route answers 500.
//!
//! A change reaches new starts in this process at once, through a write
//! through to the cache. Other processes see it within their refresh period.
//! `recompute_in_flight` also moves the SLA deadline of the runs that are in
//! flight, on every shard. It never moves a chain deadline. A chain in flight
//! keeps the deadline that its first run stored.
//!
//! A change to the concurrency limit applies to the next start. The route
//! also raises the stored cap of the live task rows on every shard. So a
//! higher limit admits the waiting starts at the next claim. It never lowers
//! a stored cap. It refuses a limit for a type with no concurrency policy. It
//! also refuses a limit for a latest-wins type, because a later drop of that
//! limit cancels runs in flight.
//!
//! The SQLite twin of the routes is in `sqlite/type_defaults.rs`. A SQLite
//! file stores no cap on a task row. It defers one workflow task at a time
//! and reads the limit at each claim. So its raise report has the same
//! shape, with no raised task.
//!
//! A change to a quota cap applies to the next admission, in every process
//! within its refresh period. Each admission reads the caps again, so no row
//! changes and no run ends. The route refuses a quota cap for a type with no
//! quota admission cap, because its starts lock no key.
//!
//! A change to a retry field applies to the next failure of any run of the
//! type, in every process within its refresh period. A schedule policy wins.
//! The route refuses a retry field for a type with no code `retry_policy`,
//! and a `retry_max_attempts` above the fleet ceiling.

use std::time::Duration;

use autumn_harvest::activity_defaults::set_live_activity_caps;
use autumn_harvest::audit::{
    self, OP_WORKFLOW_TYPE_RUN_DEFAULTS, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKFLOW_TYPE,
};
use autumn_harvest::concurrency::ConcurrencyPolicy;
use autumn_harvest::error::HarvestError;
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::quota::{QuotaLimits, QuotaLimitsPatch, QuotaPolicy};
use autumn_harvest::run_defaults::{
    RUN_DEFAULTS_TTL, RunDefaultChange, RunDefaultFields, RunDefaultOverride, RunDefaultPatch,
    get_run_default_override, raise_waiting_concurrency_caps, recompute_in_flight_sla,
    update_run_default_override,
};
use autumn_harvest::workflow_retry::{RetryLimits, RetryLimitsPatch, RetryPolicySource};
use autumn_web::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Extension, Json, Path};
use diesel_async::AsyncPgConnection;
use serde::{Deserialize, Serialize};

use crate::api::{HarvestApiState, acquire_conn, audit_context, deserialize_tristate, map_error};
use crate::shard_fanout::UnavailableShard;
use crate::state::HarvestDbPool;

pub const ROUTE: &str = "PATCH /admin/workflow-types/{workflow_name}/run-defaults";

/// The run-default fields, in whole seconds. `None` sets no value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct RunDefaultSecs {
    /// The soft SLA.
    pub sla_secs: Option<u64>,
    /// The hard execution timeout.
    pub execution_timeout_secs: Option<u64>,
    /// The cap of a continue-as-new chain (issue #2406).
    pub chain_execution_timeout_secs: Option<u64>,
    /// The concurrency limit of a new start, a count (issue #2407).
    pub concurrency_limit: Option<u32>,
    /// The quota cap on the active runs of one key (issue #2408).
    pub quota_max_active_executions: Option<u32>,
    /// The quota cap on the history bytes of one key (issue #2408).
    pub quota_max_history_bytes: Option<u64>,
    /// The quota cap on the dead letters of one key (issue #2408).
    pub quota_max_dead_letters: Option<u32>,
    /// The workflow retry `max_attempts` (issue #2409).
    pub retry_max_attempts: Option<u32>,
    /// The workflow retry `initial_interval`, in milliseconds (issue #2409).
    pub retry_initial_interval_ms: Option<u64>,
    /// The workflow retry `max_interval`, in milliseconds (issue #2409).
    pub retry_max_interval_ms: Option<u64>,
}

/// A duration in whole milliseconds.
fn millis(value: Duration) -> u64 {
    u64::try_from(value.as_millis()).unwrap_or(u64::MAX)
}

impl From<RunDefaultFields> for RunDefaultSecs {
    fn from(fields: RunDefaultFields) -> Self {
        Self {
            sla_secs: fields.sla.map(|d| d.as_secs()),
            execution_timeout_secs: fields.execution_timeout.map(|d| d.as_secs()),
            chain_execution_timeout_secs: fields.chain_execution_timeout.map(|d| d.as_secs()),
            concurrency_limit: fields.concurrency_limit,
            quota_max_active_executions: fields.quota.max_active_executions,
            quota_max_history_bytes: fields.quota.max_history_bytes,
            quota_max_dead_letters: fields.quota.max_dead_letters,
            retry_max_attempts: fields.retry.max_attempts,
            retry_initial_interval_ms: fields.retry.initial_interval.map(millis),
            retry_max_interval_ms: fields.retry.max_interval.map(millis),
        }
    }
}

/// The stored override, as the routes show it.
#[derive(Debug, Clone, Serialize)]
pub struct RunDefaultOverrideView {
    /// The soft SLA that the override sets, if any.
    pub sla_secs: Option<u64>,
    /// The hard execution timeout that the override sets, if any.
    pub execution_timeout_secs: Option<u64>,
    /// The chain cap that the override sets, if any (issue #2406).
    pub chain_execution_timeout_secs: Option<u64>,
    /// The concurrency limit that the override sets, if any (issue #2407).
    pub concurrency_limit: Option<u32>,
    /// The quota cap on active runs that the override sets, if any (issue
    /// #2408).
    pub quota_max_active_executions: Option<u32>,
    /// The quota cap on history bytes that the override sets, if any (issue
    /// #2408).
    pub quota_max_history_bytes: Option<u64>,
    /// The quota cap on dead letters that the override sets, if any (issue
    /// #2408).
    pub quota_max_dead_letters: Option<u32>,
    /// The retry `max_attempts` that the override sets, if any (issue #2409).
    pub retry_max_attempts: Option<u32>,
    /// The retry `initial_interval` that the override sets, in milliseconds
    /// (issue #2409).
    pub retry_initial_interval_ms: Option<u64>,
    /// The retry `max_interval` that the override sets, in milliseconds
    /// (issue #2409).
    pub retry_max_interval_ms: Option<u64>,
    /// The operator's stated reason.
    pub reason: Option<String>,
    /// The actor that last changed the override.
    pub updated_by: String,
    /// When the override last changed.
    pub updated_at: jiff::Timestamp,
}

impl From<RunDefaultOverride> for RunDefaultOverrideView {
    fn from(stored: RunDefaultOverride) -> Self {
        let secs = RunDefaultSecs::from(stored.fields);
        Self {
            sla_secs: secs.sla_secs,
            execution_timeout_secs: secs.execution_timeout_secs,
            chain_execution_timeout_secs: secs.chain_execution_timeout_secs,
            concurrency_limit: secs.concurrency_limit,
            quota_max_active_executions: secs.quota_max_active_executions,
            quota_max_history_bytes: secs.quota_max_history_bytes,
            quota_max_dead_letters: secs.quota_max_dead_letters,
            retry_max_attempts: secs.retry_max_attempts,
            retry_initial_interval_ms: secs.retry_initial_interval_ms,
            retry_max_interval_ms: secs.retry_max_interval_ms,
            reason: stored.reason,
            updated_by: stored.updated_by,
            updated_at: stored.updated_at,
        }
    }
}

/// The result of an in-flight recompute.
#[derive(Debug, Clone, Serialize)]
pub struct RecomputeReport {
    /// The number of runs whose SLA deadline moved.
    pub moved_runs: u64,
    /// The shards that the recompute could not reach. Their runs keep the old
    /// SLA. Send the request again to retry them.
    pub unavailable_shards: Vec<UnavailableShard>,
    /// Whether a newer change to the SLA of the type stopped this recompute.
    /// That change then decides the SLA of the in-flight runs.
    pub superseded: bool,
}

/// The result of the raise of the waiting starts (issue #2407).
#[derive(Debug, Clone, Serialize)]
pub struct ConcurrencyRaiseReport {
    /// The number of waiting task rows whose stored cap went up.
    pub raised_tasks: u64,
    /// The shards that the raise could not reach. Their waiting starts keep
    /// the old cap. Send the request again to retry them.
    pub unavailable_shards: Vec<UnavailableShard>,
    /// Whether a newer change to the limit stopped this raise.
    pub superseded: bool,
}

/// The run defaults of one workflow type.
#[derive(Debug, Clone, Serialize)]
pub struct RunDefaultsView {
    /// The workflow type name.
    pub workflow_name: String,
    /// The values declared in code.
    pub code: RunDefaultSecs,
    /// The stored override, or `null` when there is none.
    #[serde(rename = "override")]
    pub override_: Option<RunDefaultOverrideView>,
    /// The values that a new run takes, before the start clamps.
    pub effective: RunDefaultSecs,
    /// The in-flight recompute. Present only on a `PATCH` that asked for one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recompute: Option<RecomputeReport>,
    /// The raise of the waiting starts. Present only on a `PATCH` that names
    /// `concurrency_limit` or `clear_override`, for a type with a policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub concurrency_raise: Option<ConcurrencyRaiseReport>,
}

/// The body of `PATCH /admin/workflow-types/{workflow_name}/run-defaults`.
///
/// Each duration is tri-state. An absent key keeps the stored override. A
/// `null` returns the field to the code value. A number sets the override.
#[expect(
    clippy::option_option,
    reason = "serde tri-state: absent keeps, null returns to code, a value sets"
)]
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunDefaultsPatchRequest {
    #[serde(default, deserialize_with = "deserialize_tristate")]
    sla_secs: Option<Option<u64>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    execution_timeout_secs: Option<Option<u64>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    chain_execution_timeout_secs: Option<Option<u64>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    concurrency_limit: Option<Option<u32>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    quota_max_active_executions: Option<Option<u32>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    quota_max_history_bytes: Option<Option<u64>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    quota_max_dead_letters: Option<Option<u32>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    retry_max_attempts: Option<Option<u32>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    retry_initial_interval_ms: Option<Option<u64>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    retry_max_interval_ms: Option<Option<u64>>,
    #[serde(default)]
    clear_override: bool,
    reason: Option<String>,
    #[serde(default)]
    recompute_in_flight: bool,
}

impl RunDefaultsPatchRequest {
    /// The change that the request asks for.
    pub fn change<'a>(&'a self, workflow_name: &'a str, actor: &'a str) -> RunDefaultChange<'a> {
        RunDefaultChange {
            workflow_name,
            patch: self.patch(),
            clear: self.clear_override,
            actor,
            reason: self.reason.as_deref(),
        }
    }

    /// Whether the request asks to move the SLA of the runs in flight.
    pub const fn recompute_in_flight(&self) -> bool {
        self.recompute_in_flight
    }

    fn patch(&self) -> RunDefaultPatch {
        let to_duration = |value: Option<Option<u64>>| value.map(|v| v.map(Duration::from_secs));
        RunDefaultPatch {
            execution_timeout: to_duration(self.execution_timeout_secs),
            sla: to_duration(self.sla_secs),
            chain_execution_timeout: to_duration(self.chain_execution_timeout_secs),
            concurrency_limit: self.concurrency_limit,
            quota: self.quota_patch(),
            retry: self.retry_patch(),
        }
    }

    /// The retry part of the patch (issue #2409).
    fn retry_patch(&self) -> RetryLimitsPatch {
        let to_duration = |value: Option<Option<u64>>| value.map(|v| v.map(Duration::from_millis));
        RetryLimitsPatch {
            max_attempts: self.retry_max_attempts,
            initial_interval: to_duration(self.retry_initial_interval_ms),
            max_interval: to_duration(self.retry_max_interval_ms),
        }
    }

    /// The quota part of the patch (issue #2408).
    const fn quota_patch(&self) -> QuotaLimitsPatch {
        QuotaLimitsPatch {
            max_active_executions: self.quota_max_active_executions,
            max_history_bytes: self.quota_max_history_bytes,
            max_dead_letters: self.quota_max_dead_letters,
        }
    }

    const fn is_empty(&self) -> bool {
        self.sla_secs.is_none()
            && self.execution_timeout_secs.is_none()
            && self.chain_execution_timeout_secs.is_none()
            && self.concurrency_limit.is_none()
            && self.quota_patch().is_empty()
            && self.retry_max_attempts.is_none()
            && self.retry_initial_interval_ms.is_none()
            && self.retry_max_interval_ms.is_none()
            && !self.clear_override
            && !self.recompute_in_flight
    }

    /// Whether the request sets a chain cap. A `null` sets none.
    const fn sets_chain_cap(&self) -> bool {
        matches!(self.chain_execution_timeout_secs, Some(Some(_)))
    }

    /// The concurrency limit that the request sets. A `null` sets none.
    const fn sets_concurrency_limit(&self) -> Option<u32> {
        match self.concurrency_limit {
            Some(Some(limit)) => Some(limit),
            _ => None,
        }
    }

    /// Whether the request can change the effective concurrency limit.
    pub const fn touches_concurrency_limit(&self) -> bool {
        self.concurrency_limit.is_some() || self.clear_override
    }
}

/// The code values of a type, or `None` when this process does not register it.
///
/// `info` is the registered workflow of the name. `is_dag` says whether a
/// unified DAG has the name. A unified DAG counts, because its runs take the
/// values of its shadow type.
pub fn code_fields(info: Option<&WorkflowInfo>, is_dag: bool) -> Option<RunDefaultFields> {
    match info {
        Some(info) => Some(RunDefaultFields {
            execution_timeout: info.execution_timeout,
            sla: info.sla,
            chain_execution_timeout: info.chain_execution_timeout,
            concurrency_limit: info.concurrency.map(|policy| policy.limit),
            quota: info
                .quota
                .map(|policy| QuotaLimits::of(&policy))
                .unwrap_or_default(),
            retry: info
                .retry_policy
                .as_ref()
                .map(RetryLimits::of)
                .unwrap_or_default(),
        }),
        None if is_dag => Some(RunDefaultFields::default()),
        None => None,
    }
}

/// The code policies that an override applies to. A DAG declares none.
#[derive(Debug, Clone)]
pub struct CodePolicies {
    concurrency: Option<ConcurrencyPolicy>,
    quota: Option<QuotaPolicy>,
    retry: Option<RetryPolicy>,
}

impl CodePolicies {
    /// The policies of the registered workflow `info`, if any.
    pub fn of(info: Option<&WorkflowInfo>) -> Self {
        Self {
            concurrency: info.and_then(|info| info.concurrency),
            quota: info.and_then(|info| info.quota),
            retry: info.and_then(|info| info.retry_policy.clone()),
        }
    }
}

/// The values that a new run takes: the override, then code.
///
/// A latest-wins concurrency policy keeps its code limit, as at start. A
/// quota policy with no admission cap keeps its code caps, as at admission.
/// The retry fields are those of the next failure of a run that stores the
/// code policy, before the fleet ceiling.
pub fn effective_fields(
    code: RunDefaultFields,
    policies: &CodePolicies,
    stored: Option<&RunDefaultOverride>,
) -> RunDefaultFields {
    let Some(stored) = stored else {
        return code;
    };
    let (execution_timeout, sla) = stored.fields.apply(code.execution_timeout, code.sla);
    RunDefaultFields {
        execution_timeout,
        sla,
        chain_execution_timeout: stored.fields.apply_chain(code.chain_execution_timeout),
        concurrency_limit: stored
            .fields
            .apply_concurrency(policies.concurrency)
            .map(|policy| policy.limit),
        quota: stored
            .fields
            .apply_quota(policies.quota)
            .map(|policy| QuotaLimits::of(&policy))
            .unwrap_or_default(),
        retry: policies
            .retry
            .clone()
            .map(|policy| {
                RetryLimits::of(
                    &stored
                        .fields
                        .apply_retry(policy, RetryPolicySource::Type, None),
                )
            })
            .unwrap_or_default(),
    }
}

/// The reports that a `PATCH` adds to the view.
#[derive(Default)]
pub struct Reports {
    /// The in-flight recompute, when the request asked for one.
    pub recompute: Option<RecomputeReport>,
    /// The raise of the waiting starts, when the request can change the limit.
    pub concurrency_raise: Option<ConcurrencyRaiseReport>,
}

/// The view of the run defaults of `workflow_name`.
pub fn view(
    workflow_name: &str,
    code: RunDefaultFields,
    policies: &CodePolicies,
    stored: Option<RunDefaultOverride>,
    reports: Reports,
) -> RunDefaultsView {
    let effective = effective_fields(code, policies, stored.as_ref());
    RunDefaultsView {
        workflow_name: workflow_name.to_string(),
        code: code.into(),
        override_: stored.map(Into::into),
        effective: effective.into(),
        recompute: reports.recompute,
        concurrency_raise: reports.concurrency_raise,
    }
}

/// The 404 of a type that this process does not register.
pub fn not_registered(workflow_name: &str) -> AutumnError {
    AutumnError::not_found_msg(format!("workflow type '{workflow_name}' is not registered"))
}

/// `GET /admin/workflow-types/{workflow_name}/run-defaults`.
pub async fn get_run_defaults(
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
) -> Result<Json<RunDefaultsView>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let info = runtime.registry().workflows.get(&workflow_name);
    let code = code_fields(info, runtime.is_registered_dag(&workflow_name))
        .ok_or_else(|| not_registered(&workflow_name))?;
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    let stored = get_run_default_override(&mut conn, &workflow_name)
        .await
        .map_err(map_error)?;
    let policies = CodePolicies::of(info);
    Ok(Json(view(
        &workflow_name,
        code,
        &policies,
        stored,
        Reports::default(),
    )))
}

/// One `workflow_type.run_defaults` audit row. `error_summary` is `None`
/// for a succeeded change.
const fn audit_record<'a>(
    ctx: (&'a str, &'a str, Option<&'a str>),
    workflow_name: &'a str,
    error_summary: Option<&'a str>,
) -> NewAuditRecord<'a> {
    let (actor, source, request_id) = ctx;
    NewAuditRecord {
        actor,
        operation: OP_WORKFLOW_TYPE_RUN_DEFAULTS,
        target_type: TARGET_WORKFLOW_TYPE,
        target_id: Some(workflow_name),
        route_or_command: ROUTE,
        request_id,
        idempotency_key: None,
        status: if error_summary.is_some() {
            STATUS_FAILED
        } else {
            STATUS_SUCCEEDED
        },
        error_summary,
        shard_id: None,
        source,
    }
}

/// Insert one failed `workflow_type.run_defaults` audit row.
///
/// The insert is best effort. A failed insert logs its error, and the
/// request keeps its own error.
async fn audit_patch(
    conn: &mut AsyncPgConnection,
    ctx: (&str, &str, Option<&str>),
    workflow_name: &str,
    error_summary: &str,
) {
    let record = audit_record(ctx, workflow_name, Some(error_summary));
    if let Err(error) = audit::insert_audit(conn, &record).await {
        tracing::warn!(error = %error, workflow_name, "audit insert failed for run defaults");
    }
}

/// A change that a `PATCH` applies to the rows of a type on every shard.
#[derive(Debug, Clone, Copy)]
pub enum ShardJob {
    /// Move the SLA of the in-flight runs (issue #2387).
    Recompute {
        code_sla: Option<Duration>,
        sla: Option<Duration>,
    },
    /// Raise the stored cap of the live workflow task rows (issue #2407).
    Raise { code: ConcurrencyPolicy, limit: u32 },
    /// Set the stored cap of the live task rows of an activity.
    ActivityCaps { code_cap: u32, cap: u32 },
}

impl ShardJob {
    /// Run the job on one shard. Returns the changed rows, the rows left
    /// unresolved and whether a newer change stopped the job. `workflow_name`
    /// is the activity name for an activity job.
    async fn run(
        self,
        conn: &mut AsyncPgConnection,
        store: Option<&mut AsyncPgConnection>,
        workflow_name: &str,
    ) -> Result<(u64, u64, bool), HarvestError> {
        match self {
            Self::Recompute { code_sla, sla } => {
                recompute_in_flight_sla(conn, store, workflow_name, code_sla, sla)
                    .await
                    .map(|done| (done.moved, 0, done.superseded))
            }
            Self::Raise { code, limit } => {
                raise_waiting_concurrency_caps(conn, store, workflow_name, code, limit)
                    .await
                    .map(|done| (done.raised, 0, done.superseded))
            }
            Self::ActivityCaps { code_cap, cap } => {
                set_live_activity_caps(conn, store, workflow_name, code_cap, cap)
                    .await
                    .map(|done| (done.rewritten, done.unresolved, done.superseded))
            }
        }
    }
}

/// The result of one [`ShardJob`] on every shard.
#[derive(Debug, Default)]
pub struct ShardPass {
    /// The rows that the job changed.
    pub changed: u64,
    /// The rows that the job could not change, because another transaction
    /// held them.
    pub unresolved: u64,
    /// The shards that the job could not reach.
    pub unavailable_shards: Vec<UnavailableShard>,
    /// Whether a newer change stopped the job.
    pub superseded: bool,
}

/// Run `job` on every shard.
///
/// One unreachable shard does not stop the others. The pass names it. A
/// shard other than the default one also takes a default-shard connection,
/// so the job can read the stored override before each batch. It takes it
/// only while it holds no other default-shard connection, so a pool of one
/// is enough. A superseded job stops the pass, because a newer change owns
/// the rows now.
async fn on_every_shard(pool: &HarvestDbPool, workflow_name: &str, job: ShardJob) -> ShardPass {
    let default_shard = pool.default_shard();
    let mut pass = ShardPass::default();
    for (shard, shard_pool) in pool.iter_shards() {
        let shard_id = shard.as_i32();
        let on_default =
            shard == default_shard || pool.sharded_pool().same_physical_pool(shard, default_shard);
        let outcome = async {
            let mut conn = acquire_conn(shard_pool).await.map_err(|e| e.to_string())?;
            let mut store = if on_default {
                None
            } else {
                Some(
                    acquire_conn(pool.default_pool())
                        .await
                        .map_err(|e| e.to_string())?,
                )
            };
            job.run(&mut conn, store.as_deref_mut(), workflow_name)
                .await
                .map_err(|error| error.to_string())
        }
        .await;
        match outcome {
            Ok((changed, unresolved, superseded)) => {
                pass.changed += changed;
                pass.unresolved += unresolved;
                if superseded {
                    pass.superseded = true;
                    break;
                }
            }
            Err(reason) => pass
                .unavailable_shards
                .push(UnavailableShard { shard_id, reason }),
        }
    }
    if !pass.unavailable_shards.is_empty() {
        let shard_ids: Vec<i32> = pass
            .unavailable_shards
            .iter()
            .map(|shard| shard.shard_id)
            .collect();
        tracing::warn!(
            workflow_name,
            ?job,
            ?shard_ids,
            "run-defaults job could not reach every shard"
        );
    }
    pass
}

/// The base wait before the settle passes of the live rows (issue #2407).
///
/// Another process applies the new limit only after its cache reloads,
/// within [`RUN_DEFAULTS_TTL`] plus one refresh period. A start that it
/// stores before then takes the old cap. A settle raise lifts that start. It
/// also lifts a row that an earlier raise skipped, because another
/// transaction held it.
pub const CONCURRENCY_RAISE_SETTLE_DELAY: Duration =
    Duration::from_secs(2 * RUN_DEFAULTS_TTL.as_secs());

/// The settle raises run at these multiples of the base wait: 10 seconds,
/// 1 minute and 5 minutes with [`CONCURRENCY_RAISE_SETTLE_DELAY`].
///
/// A later raise lifts a row that an earlier one missed. For example, a
/// caller transaction can hold an uncommitted start through the first one.
pub const SETTLE_MULTIPLES: [u32; 3] = [1, 6, 30];

/// Raise the stored cap of the live rows of a type on every shard, now and
/// again at each settle wait (issue #2407).
async fn raise_on_every_shard(
    api_state: &HarvestApiState,
    pool: &HarvestDbPool,
    workflow_name: &str,
    code: ConcurrencyPolicy,
    limit: u32,
) -> Result<ConcurrencyRaiseReport, AutumnError> {
    let pass = settle_on_every_shard(
        api_state,
        pool,
        workflow_name,
        ShardJob::Raise { code, limit },
    )
    .await?;
    Ok(ConcurrencyRaiseReport {
        raised_tasks: pass.changed,
        unavailable_shards: pass.unavailable_shards,
        superseded: pass.superseded,
    })
}

/// Run `job` on every shard, now and again at each settle wait.
///
/// Another process applies a change only after its cache reloads. A row
/// that it stores before then takes the old value. A settle pass sets that
/// row. Each pass runs in its own task, so a client that disconnects stops
/// none of them. The result is the first pass. A settle pass logs a shard
/// that it could not reach. A settle pass stops when a newer change replaced
/// the value.
pub async fn settle_on_every_shard(
    api_state: &HarvestApiState,
    pool: &HarvestDbPool,
    workflow_name: &str,
    job: ShardJob,
) -> Result<ShardPass, AutumnError> {
    let first = {
        let pool = pool.clone();
        let workflow_name = workflow_name.to_string();
        tokio::spawn(async move { on_every_shard(&pool, &workflow_name, job).await })
    };
    let base = api_state.concurrency_raise_settle_delay();
    let pool = pool.clone();
    let name = workflow_name.to_string();
    tokio::spawn(async move {
        let mut waited = Duration::ZERO;
        for multiple in SETTLE_MULTIPLES {
            let at = base * multiple;
            tokio::time::sleep(at.saturating_sub(waited)).await;
            waited = at;
            if on_every_shard(&pool, &name, job).await.superseded {
                break;
            }
        }
    });
    first.await.map_err(|error| {
        AutumnError::internal_server_error_msg(format!("shard pass failed: {error}"))
    })
}

/// The reason to refuse the concurrency limit of a request, if any.
///
/// A latest-wins start cancels runs down to its limit. Any later drop of an
/// override, a clear included, would then cancel runs in flight. So a
/// latest-wins type refuses every override.
fn refuse_concurrency_limit(
    request: &RunDefaultsPatchRequest,
    policy: Option<ConcurrencyPolicy>,
) -> Option<String> {
    request.sets_concurrency_limit()?;
    let Some(policy) = policy else {
        return Some(
            "the type declares no concurrency policy, so concurrency_limit is refused".to_string(),
        );
    };
    policy.on_conflict.is_cancel_running().then(|| {
        "the type is latest-wins (cancel_running), so concurrency_limit is refused: \
         a later drop of the limit would cancel runs in flight"
            .to_string()
    })
}

/// The reason to refuse the quota caps of a request, if any (issue #2408).
///
/// A type with no quota admission cap stamps and locks no key for one. So a
/// cap that an override adds could not apply on every path. A `null` sets no
/// cap, so it is never refused.
fn refuse_quota_caps(
    request: &RunDefaultsPatchRequest,
    policy: Option<QuotaPolicy>,
) -> Option<String> {
    if !request.quota_patch().sets_any() || policy.is_some_and(|p| p.has_any_cap()) {
        return None;
    }
    Some(
        "the type declares no quota admission cap (max_active_executions, \
         max_history_bytes or max_dead_letters), so quota_max_* is refused"
            .to_string(),
    )
}

/// The reason to refuse the retry fields of a request, if any (issue #2409).
///
/// A run of a type with no code policy stores none, so a retry field has no
/// policy to apply to. `ceiling` is the fleet ceiling on `max_attempts`. A
/// start clamps a code value to it, so an override value above it is
/// refused. A `null` sets no field, so it is never refused.
fn refuse_retry_fields(
    request: &RunDefaultsPatchRequest,
    policy: Option<&RetryPolicy>,
    ceiling: Option<u32>,
) -> Option<String> {
    let retry = request.retry_patch();
    if !retry.sets_any() {
        return None;
    }
    if policy.is_none() {
        return Some(
            "the type declares no retry_policy, so retry_max_attempts, \
             retry_initial_interval_ms and retry_max_interval_ms are refused"
                .to_string(),
        );
    }
    match (retry.max_attempts.flatten(), ceiling) {
        (Some(n), Some(ceiling)) if n > ceiling => Some(format!(
            "retry_max_attempts must be at most the fleet ceiling ({ceiling})"
        )),
        _ => None,
    }
}

/// The fleet ceiling on `max_attempts` of this process (issue #2409).
///
/// The API start path and the registry each hold one. The lower one wins.
pub fn attempts_ceiling(api: Option<u32>, registry: Option<u32>) -> Option<u32> {
    match (api, registry) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The reason to refuse a request for a registered type, if any.
///
/// `is_dag` says whether a unified DAG has the name. `ceiling` is the fleet
/// ceiling on `max_attempts`.
pub fn refusal(
    request: &RunDefaultsPatchRequest,
    is_dag: bool,
    ceiling: Option<u32>,
    policies: &CodePolicies,
) -> Option<String> {
    if request.sets_chain_cap() && is_dag {
        return Some(
            "a DAG declares no chain cap, so chain_execution_timeout_secs is refused".to_string(),
        );
    }
    refuse_concurrency_limit(request, policies.concurrency)
        .or_else(|| refuse_quota_caps(request, policies.quota))
        .or_else(|| refuse_retry_fields(request, policies.retry.as_ref(), ceiling))
}

/// The request of a `PATCH`, or the summary of its 400.
///
/// The handler unwraps the body, so a bad body is the 400 of the route with
/// an audit row, not the plain-text 422 of axum.
pub fn parse_request(
    request: Result<Json<RunDefaultsPatchRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<RunDefaultsPatchRequest, String> {
    match request {
        Ok(Json(request)) if request.is_empty() => Err(String::from(
            "empty patch: set sla_secs, execution_timeout_secs, \
             chain_execution_timeout_secs, concurrency_limit, \
             quota_max_active_executions, quota_max_history_bytes, \
             quota_max_dead_letters, retry_max_attempts, \
             retry_initial_interval_ms, retry_max_interval_ms, clear_override \
             or recompute_in_flight",
        )),
        Ok(Json(request)) => Ok(request),
        Err(rejection) => Err(format!("invalid request body: {}", rejection.body_text())),
    }
}

/// The error of a failed override write.
///
/// A bad override is a 400. Any other failure maps as `map_error` does.
pub fn write_error(error: HarvestError) -> AutumnError {
    match error {
        HarvestError::Config(message) => {
            AutumnError::bad_request_msg(format!("invalid run-default override: {message}"))
        }
        other => map_error(other),
    }
}

/// The report of the concurrency raise of a backend that stores no cap.
///
/// The SQLite backend defers one workflow task at a time and reads the
/// limit at each claim. So a waiting start needs no raise. The report keeps
/// the shape of the Postgres raise.
#[cfg(feature = "sqlite")]
pub const fn no_raise() -> ConcurrencyRaiseReport {
    ConcurrencyRaiseReport {
        raised_tasks: 0,
        unavailable_shards: Vec::new(),
        superseded: false,
    }
}

/// Whether a `PATCH` reports a concurrency raise.
///
/// It does when the request can change the limit of a type with a policy.
pub const fn raises_concurrency(
    request: &RunDefaultsPatchRequest,
    policies: &CodePolicies,
    effective: RunDefaultFields,
) -> Option<(ConcurrencyPolicy, u32)> {
    match (policies.concurrency, effective.concurrency_limit) {
        (Some(policy), Some(limit)) if request.touches_concurrency_limit() => Some((policy, limit)),
        _ => None,
    }
}

/// `PATCH /admin/workflow-types/{workflow_name}/run-defaults`.
pub async fn patch_run_defaults(
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
    headers: axum::http::HeaderMap,
    request: Result<Json<RunDefaultsPatchRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<RunDefaultsView>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let ctx = (actor.as_str(), source.as_str(), request_id.as_deref());

    let request = match parse_request(request) {
        Ok(request) => request,
        Err(summary) => {
            audit_patch(&mut conn, ctx, &workflow_name, &summary).await;
            return Err(AutumnError::bad_request_msg(summary));
        }
    };
    let info = runtime.registry().workflows.get(&workflow_name);
    let is_dag = runtime.is_registered_dag(&workflow_name);
    let Some(code) = code_fields(info, is_dag) else {
        audit_patch(
            &mut conn,
            ctx,
            &workflow_name,
            "workflow type not registered",
        )
        .await;
        return Err(not_registered(&workflow_name));
    };
    let policies = CodePolicies::of(info);
    let ceiling = attempts_ceiling(
        api_state.max_workflow_attempts(),
        runtime.registry().max_workflow_attempts_ceiling,
    );
    if let Some(summary) = refusal(&request, is_dag, ceiling, &policies) {
        audit_patch(&mut conn, ctx, &workflow_name, &summary).await;
        return Err(AutumnError::bad_request_msg(summary));
    }

    let change = request.change(&workflow_name, &actor);
    let stored = match commit_change(&mut conn, ctx, &change).await {
        Ok(stored) => stored,
        Err(failure) => {
            let error = match failure {
                ChangeFailure::Write(error) | ChangeFailure::Audit(error) => error,
            };
            let summary = error.to_string();
            audit_patch(&mut conn, ctx, &workflow_name, &summary).await;
            return Err(write_error(error));
        }
    };
    // Write through after the commit, so this process applies the change to
    // its next start. A change that rolled back never reaches the cache.
    let cache = runtime.registry().run_defaults();
    cache.write_through(
        &workflow_name,
        stored.as_ref().map(|s| s.fields).unwrap_or_default(),
    );
    // The recompute takes its own connections, the default shard among them.
    // Holding this one would starve a small pool.
    drop(conn);

    let effective = effective_fields(code, &policies, stored.as_ref());
    let reports = PassInput {
        api_state: &api_state,
        pool: &pool,
        workflow_name: &workflow_name,
        request: &request,
    }
    .run(code, &policies, effective)
    .await?;
    Ok(Json(view(&workflow_name, code, &policies, stored, reports)))
}

/// Why a change did not commit.
enum ChangeFailure {
    /// The store refused or failed the write.
    Write(HarvestError),
    /// The audit insert failed, so the write rolled back.
    Audit(HarvestError),
}

impl From<diesel::result::Error> for ChangeFailure {
    fn from(error: diesel::result::Error) -> Self {
        Self::Write(error.into())
    }
}

/// Write the change and its succeeded audit row in one transaction.
///
/// So a change never applies without its audit row. A failed audit insert
/// rolls the change back, and the route answers 500.
async fn commit_change(
    conn: &mut AsyncPgConnection,
    ctx: (&str, &str, Option<&str>),
    change: &RunDefaultChange<'_>,
) -> Result<Option<RunDefaultOverride>, ChangeFailure> {
    use diesel_async::AsyncConnection;

    let record = audit_record(ctx, change.workflow_name, None);
    Box::pin(conn.transaction(async |conn| {
        let stored = update_run_default_override(conn, change)
            .await
            .map_err(ChangeFailure::Write)?;
        audit::insert_audit(conn, &record)
            .await
            .map_err(ChangeFailure::Audit)?;
        Ok(stored)
    }))
    .await
}

/// What the shard passes of a `PATCH` read.
struct PassInput<'a> {
    api_state: &'a HarvestApiState,
    pool: &'a HarvestDbPool,
    workflow_name: &'a str,
    request: &'a RunDefaultsPatchRequest,
}

impl PassInput<'_> {
    /// Run the passes that the request asks for after its write commits.
    ///
    /// The SLA recompute runs when the request asks for it. The concurrency
    /// raise runs when the request can change the limit of a type with a
    /// policy. A retry or quota change needs no pass, because no row stores
    /// the override.
    async fn run(
        self,
        code: RunDefaultFields,
        policies: &CodePolicies,
        effective: RunDefaultFields,
    ) -> Result<Reports, AutumnError> {
        let recompute = if self.request.recompute_in_flight() {
            let job = ShardJob::Recompute {
                code_sla: code.sla,
                sla: effective.sla,
            };
            let pass = on_every_shard(self.pool, self.workflow_name, job).await;
            Some(RecomputeReport {
                moved_runs: pass.changed,
                unavailable_shards: pass.unavailable_shards,
                superseded: pass.superseded,
            })
        } else {
            None
        };
        let concurrency_raise = match raises_concurrency(self.request, policies, effective) {
            Some((policy, limit)) => Some(
                raise_on_every_shard(self.api_state, self.pool, self.workflow_name, policy, limit)
                    .await?,
            ),
            None => None,
        };
        Ok(Reports {
            recompute,
            concurrency_raise,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{CodePolicies, RunDefaultsPatchRequest, attempts_ceiling, refusal};
    use autumn_harvest::policy::RetryPolicy;

    fn request(body: serde_json::Value) -> RunDefaultsPatchRequest {
        serde_json::from_value(body).expect("a valid body")
    }

    fn retrying() -> CodePolicies {
        CodePolicies {
            concurrency: None,
            quota: None,
            retry: Some(RetryPolicy::default()),
        }
    }

    /// The lower of the two ceilings wins, and one ceiling alone applies.
    #[test]
    fn the_lower_attempts_ceiling_wins() {
        assert_eq!(attempts_ceiling(Some(5), Some(3)), Some(3));
        assert_eq!(attempts_ceiling(Some(2), None), Some(2));
        assert_eq!(attempts_ceiling(None, Some(4)), Some(4));
        assert_eq!(attempts_ceiling(None, None), None);
    }

    /// Both backends refuse a `retry_max_attempts` above the ceiling with
    /// the same text, and accept one at the ceiling.
    #[test]
    fn a_retry_max_attempts_above_the_ceiling_is_refused() {
        let over = request(serde_json::json!({ "retry_max_attempts": 4 }));
        assert_eq!(
            refusal(&over, false, Some(3), &retrying()).as_deref(),
            Some("retry_max_attempts must be at most the fleet ceiling (3)")
        );
        let at = request(serde_json::json!({ "retry_max_attempts": 3 }));
        assert_eq!(refusal(&at, false, Some(3), &retrying()), None);
        assert_eq!(refusal(&over, false, None, &retrying()), None);
    }

    /// A DAG refuses a chain cap, and a `null` sets none.
    #[test]
    fn a_dag_refuses_a_chain_cap() {
        let none = CodePolicies::of(None);
        let set = request(serde_json::json!({ "chain_execution_timeout_secs": 60 }));
        assert!(refusal(&set, true, None, &none).is_some());
        assert_eq!(refusal(&set, false, None, &none), None);
        let clear = request(serde_json::json!({ "chain_execution_timeout_secs": null }));
        assert_eq!(refusal(&clear, true, None, &none), None);
    }
}
