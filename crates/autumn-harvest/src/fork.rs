//! Non-destructive fork of a workflow run (issue #2000).
//!
//! A fork copies a history prefix of a source run to a new execution with a
//! new workflow id. It never writes a source row, so it accepts a run in any
//! state. See `docs/design/DESIGN-2000.md`.
//!
//! # Effects
//!
//! [`ForkEffects::Recorded`] is the default. In this mode, the fork never runs
//! an effect for real:
//!
//! - A remote activity gets a caller override, or the result that the source
//!   recorded for the same name, occurrence and input. With neither, it fails
//!   with [`ERROR_TYPE_FORK_EFFECT_UNAVAILABLE`]. The worker resolves it in the
//!   transaction that schedules it, so no worker runs it.
//! - A local activity, a child workflow, an external activity, an external
//!   signal and an external cancel fail the fork run before they run.
//! - Completion callbacks and completion triggers do not fire.
//!
//! [`ForkEffects::Live`] runs effects for real. The caller must ask for it.
//! [`ForkEffects::LiveQuiet`] runs effects for real too, but its terminal path
//! sends no completion callback and fires no completion trigger (issue #2378).

use crate::schema::harvest_workflow_executions_ext;
use jiff_diesel::ToDiesel;
use std::collections::{BTreeMap, HashMap, HashSet};

use diesel::prelude::*;
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl, SelectableHelper};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::cached_stmt::CachePreparedDsl as _;
use crate::context::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult, database_error};
pub use crate::event::ForkEffects;
use crate::event::WorkflowEvent;
use crate::models::{HarvestEvent, WorkflowExecution};
use crate::payload_codec::PayloadCodecs;
use crate::reset::{
    ResetInvalidPoint, ResetPlan, ResetPoint, ResetSkipReason, enqueue_fork_workflow_task,
};
use crate::schema::{harvest_events, harvest_task_queue, harvest_workflow_executions};
use crate::types::{ActivityExecId, ExecutionId, ShardId, StartSource};
use crate::worker::HandlerRegistry;

/// Error type of an activity that a recorded fork cannot serve.
pub const ERROR_TYPE_FORK_EFFECT_UNAVAILABLE: &str = "ForkEffectUnavailable";

/// Request body of `POST /workflows/{id}/fork`.
///
/// An unknown field is an error, so a typo such as `"effect"` cannot pass
/// silently.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowForkRequest {
    /// Where the fork starts. `None` means event `0` (`WorkflowStarted`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_point: Option<ResetPoint>,
    /// Operator-supplied reason.
    #[serde(default)]
    pub reason: String,
    /// Operator identity for audit.
    #[serde(default)]
    pub operator_id: String,
    /// How the fork resolves an effect. The default is `recorded`.
    #[serde(default)]
    pub effects: ForkEffects,
    /// Workflow id of the fork. `None` derives a new id from the source id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    /// Input of the fork. Needs fork point `0`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    /// Results that replace the results of activities after the fork point.
    /// An override applies in both effects modes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub activity_overrides: Vec<ForkActivityOverride>,
}

impl WorkflowForkRequest {
    fn normalized(mut self) -> Self {
        self.reason = non_empty_or(&self.reason, "workflow fork requested");
        self.operator_id = non_empty_or(&self.operator_id, "unknown");
        // A caller-chosen id stays verbatim, as for a start or a rerun. A
        // blank id is refused later.
        self
    }
}

fn non_empty_or(value: &str, fallback: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        fallback.to_string()
    } else {
        value.to_string()
    }
}

/// One activity result that the caller sets for a fork.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkActivityOverride {
    /// Name of the activity.
    pub activity_name: String,
    /// 1-based count of `ActivityScheduled` events with this name.
    pub occurrence: u32,
    /// The result that the activity returns in the fork.
    pub output: Value,
}

/// Result of a committed fork.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkResult {
    /// The new execution.
    pub new_exec_id: ExecutionId,
    /// Workflow id of the new execution.
    pub workflow_id: String,
    /// The source execution. The fork did not change it.
    pub forked_from_exec_id: ExecutionId,
    /// Last source event copied into the fork.
    pub fork_event_id: i64,
    /// Number of source events copied into the fork.
    pub events_carried_over: usize,
    /// How the fork resolves an effect.
    pub effects: ForkEffects,
}

/// Errors of a fork.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowForkError {
    /// The fork point is not a valid decision boundary.
    #[error(transparent)]
    InvalidPoint(#[from] ResetInvalidPoint),
    /// The source history holds a continue-as-new.
    #[error("continue-as-new histories cannot be forked")]
    ContinueAsNew,
    /// The source payloads were erased (issue #495).
    #[error("workflow execution {exec_id} had its payloads erased, so it cannot be forked")]
    ErasedSource {
        /// The source execution.
        exec_id: ExecutionId,
    },
    /// Recorded mode cannot serve an effect after the fork point.
    #[error(
        "recorded mode cannot serve {kind} at event {event_id}; fork with effects = live to run it"
    )]
    UnservableEffect {
        /// The event type of the effect.
        kind: String,
        /// The source event id of the effect.
        event_id: i64,
    },
    /// The carried history holds a mutex grant.
    #[error(
        "event {event_id} grants durable mutex '{key}'; a fork cannot inherit a mutex, so fork \
         before the grant"
    )]
    CarriedMutex {
        /// The mutex key.
        key: String,
        /// The source event id of the grant.
        event_id: i64,
    },
    /// An input or an activity override is not valid.
    #[error("invalid fork override: {message}")]
    InvalidOverride {
        /// What is wrong.
        message: String,
    },
    /// A row in the fork lineage is marked as a fork, but its source
    /// reference is missing or is not a UUID. Its erasure cannot be ruled
    /// out, so the walk fails closed.
    #[error(
        "the fork lineage of workflow execution {exec_id} has a malformed source reference, \
         so its erasure cannot be ruled out"
    )]
    LineageMalformed {
        /// The fork row whose reference is malformed.
        exec_id: ExecutionId,
    },
    /// The workflow type of the source is not registered on this node. A
    /// fork of it would fail on every worker, so it is refused, as a rerun
    /// is.
    #[error("workflow type '{workflow_name}' is not registered on this node")]
    WorkflowNotRegistered {
        /// The workflow type of the source.
        workflow_name: String,
    },
    /// Another live run holds the workflow id.
    #[error("workflow id '{workflow_id}' is in use by another run")]
    WorkflowIdInUse {
        /// The workflow id.
        workflow_id: String,
    },
    /// A run in the fork lineage no longer exists, or a shard migration sealed
    /// it. Its erasure cannot be ruled out.
    #[error(
        "fork lineage ancestor {exec_id} no longer exists on this shard, so its erasure cannot \
         be ruled out"
    )]
    LineageGap {
        /// The missing ancestor.
        exec_id: ExecutionId,
    },
    /// The fork lineage is deeper than the erased-lineage scan.
    #[error(
        "the fork lineage is deeper than {depth} links, so no erased ancestor can be ruled out"
    )]
    LineageTooDeep {
        /// The scan bound.
        depth: usize,
    },
    /// The fork history reaches a worker history cap (issue #1804). The first
    /// workflow task would dead-letter the fork, so it is refused.
    #[error(
        "the fork would store {observed} history {measure}, which reaches the cap of {cap}; fork \
         at an earlier point or with fewer overrides"
    )]
    HistoryCapReached {
        /// The capped measure: `events` or `bytes`.
        measure: &'static str,
        /// The prospective value of the measure.
        observed: u64,
        /// The cap.
        cap: u64,
    },
    /// The source shard cannot take the fork, or the business key cannot be
    /// checked on every shard.
    #[error("{message}")]
    ShardRefused {
        /// What blocks the fork.
        message: String,
    },
    /// A storage or database error.
    #[error(transparent)]
    Harvest(#[from] HarvestError),
}

impl From<diesel::result::Error> for WorkflowForkError {
    fn from(error: diesel::result::Error) -> Self {
        Self::Harvest(database_error(error))
    }
}

/// Fork `source_id` to a new execution. The source is never changed.
///
/// The fork runs in one transaction. It holds a `FOR SHARE` lock on the source
/// row, so an erasure cannot commit between the erasure check and the copy.
/// It reads source rows and inserts only new rows.
///
/// # Errors
///
/// Returns [`WorkflowForkError`] when the source or the request is not valid,
/// or when a write fails.
pub async fn fork_workflow_execution(
    conn: &mut AsyncPgConnection,
    source_id: ExecutionId,
    request: WorkflowForkRequest,
    registry: Option<&HandlerRegistry>,
) -> Result<ForkResult, WorkflowForkError> {
    let request = request.normalized();
    let codecs = registry.map_or(&*crate::store::DEFAULT_PAYLOAD_CODECS, |reg| {
        reg.payload_codecs()
    });
    // The first workflow task raises a dispatch hint (issue #1312). The
    // buffering scope holds the hint until the transaction commits.
    crate::dispatch::buffered_settled(Box::pin(
        conn.transaction::<ForkResult, WorkflowForkError, _>(async |conn| {
            let offloader = registry.and_then(HandlerRegistry::payload_offloader);
            fork_in_transaction(conn, source_id, &request, registry, codecs, offloader).await
        }),
    ))
    .await
}

/// [`fork_workflow_execution`], with `codecs`, an optional `offloader` and no
/// handler registry (issue #2378).
///
/// A caller with no registry passes the payload codecs and the offloader of
/// its workers. With no registry, the fork does not check that the workflow
/// type is registered, as for [`fork_workflow_execution`] with `None`.
///
/// # Errors
///
/// As [`fork_workflow_execution`].
pub async fn fork_workflow_execution_with_codecs(
    conn: &mut AsyncPgConnection,
    source_id: ExecutionId,
    request: WorkflowForkRequest,
    codecs: &PayloadCodecs,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
) -> Result<ForkResult, WorkflowForkError> {
    let request = request.normalized();
    crate::dispatch::buffered_settled(Box::pin(
        conn.transaction::<ForkResult, WorkflowForkError, _>(async |conn| {
            fork_in_transaction(conn, source_id, &request, None, codecs, offloader).await
        }),
    ))
    .await
}

/// [`fork_workflow_execution`], with its success audit row in the same
/// transaction.
///
/// A fork leaves its source as it was, so a retry of the request makes
/// another fork. An audit insert after the commit could fail and report a
/// retryable error for a fork that exists. Here the audit row and the fork
/// commit together, or neither does.
///
/// # Errors
///
/// As [`fork_workflow_execution`]. A failed audit insert returns
/// [`WorkflowForkError::Harvest`], and the fork rolls back.
pub async fn fork_workflow_execution_audited(
    conn: &mut AsyncPgConnection,
    source_id: ExecutionId,
    request: WorkflowForkRequest,
    registry: Option<&HandlerRegistry>,
    audit: &crate::models::NewAuditRecord<'_>,
) -> Result<ForkResult, WorkflowForkError> {
    let request = request.normalized();
    let codecs = registry.map_or(&*crate::store::DEFAULT_PAYLOAD_CODECS, |reg| {
        reg.payload_codecs()
    });
    crate::dispatch::buffered_settled(Box::pin(
        conn.transaction::<ForkResult, WorkflowForkError, _>(async |conn| {
            let offloader = registry.and_then(HandlerRegistry::payload_offloader);
            let result =
                fork_in_transaction(conn, source_id, &request, registry, codecs, offloader).await?;
            crate::audit::insert_audit(conn, audit).await?;
            Ok(result)
        }),
    ))
    .await
}

async fn fork_in_transaction(
    conn: &mut AsyncPgConnection,
    source_id: ExecutionId,
    request: &WorkflowForkRequest,
    registry: Option<&HandlerRegistry>,
    codecs: &PayloadCodecs,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
) -> Result<ForkResult, WorkflowForkError> {
    let source = load_fork_source(conn, source_id, request, registry).await?;

    let rows = crate::reset::load_event_rows(conn, source_id).await?;
    let events = decode_rows(&rows, codecs)?;
    let fork_event_id = match &request.fork_point {
        None => 0,
        Some(point) => {
            crate::reset::resolve_reset_point(&events, point).map_err(skip_reason_to_error)?
        }
    };
    let plan = validate_fork(&events, fork_event_id, request)?;

    let workflow_id = fork_workflow_id(conn, &source, request).await?;

    let new_exec_id = ExecutionId::new_for_shard(ShardId::new(source.shard_id));
    let (input, memo) = fork_columns(codecs, &source, request)?;
    let quota = admit_fork(conn, registry, &source, request, codecs, new_exec_id).await?;
    let quota_key = quota.as_ref().map(|(key, _)| key.as_str());
    let row = crate::reset::ForkRow {
        workflow_id: &workflow_id,
        input,
        memo,
        start_source: StartSource::Fork,
        quota_key,
        // The row keeps the callback targets of its source. A recorded fork
        // never sends them, because the terminal path checks its marker. A
        // later live fork of this fork then sends them.
        completion_callbacks: source.completion_callbacks.clone(),
        assigned_build_id: fork_build(conn, &source, fork_event_id, new_exec_id).await?,
    };
    let fork = match crate::reset::insert_fork_row(conn, &source, new_exec_id, row).await {
        Ok(fork) => fork,
        Err(diesel::result::Error::DatabaseError(
            diesel::result::DatabaseErrorKind::UniqueViolation,
            _,
        )) => return Err(WorkflowForkError::WorkflowIdInUse { workflow_id }),
        Err(error) => return Err(error.into()),
    };

    let start_input = match &request.input {
        Some(input) => Some(stored_start_input(&events, input, codecs, offloader).await?),
        None => None,
    };
    let copied = copy_prefix(
        conn,
        new_exec_id,
        &rows,
        fork_event_id,
        start_input.as_ref().map(|(input, _)| input),
    )
    .await?;
    let kept_input = request.input.is_none().then_some(&source.input);
    share_payload_refs(
        conn,
        (source_id, new_exec_id),
        &copied,
        kept_input,
        &events[..plan.events_carried_over],
        start_input
            .as_ref()
            .map_or(&[], |(_, refs)| refs.as_slice()),
    )
    .await?;
    let tail = fork_tail(source_id, fork_event_id, request);
    let tail_start = i32::try_from(plan.events_carried_over)
        .map_err(|_| HarvestError::Database("fork carried too many events".to_string()))?;
    crate::store::append_events_offloaded_with_codecs(
        conn,
        new_exec_id,
        &tail,
        tail_start,
        offloader,
        codecs,
    )
    .await?;
    let history_quota = quota
        .as_ref()
        .and_then(|(key, limit)| limit.map(|limit| (key.as_str(), limit)));
    check_stored_history(
        conn,
        registry,
        &source.workflow_name,
        new_exec_id,
        history_quota,
    )
    .await?;
    // A fork is admitted as a fresh start, so its first task is a new start in
    // the claim order (issue #1824). Its quota key is also its fairness key
    // (issue #1976).
    enqueue_fork_workflow_task(conn, &fork, quota_key, new_exec_id, registry, true).await?;

    Ok(ForkResult {
        new_exec_id,
        workflow_id,
        forked_from_exec_id: source_id,
        fork_event_id,
        events_carried_over: plan.events_carried_over,
        effects: request.effects,
    })
}

/// The build that runs the fork.
///
/// A fork at point 0 carries no decision to replay. So it takes the build of
/// a fresh start under the current policy of its queue. A retired source
/// build then cannot strand it. A carried prefix needs a build that can
/// replay it, so the fork keeps the source build, as a reset does.
async fn fork_build(
    conn: &mut AsyncPgConnection,
    source: &WorkflowExecution,
    fork_event_id: i64,
    new_exec_id: ExecutionId,
) -> HarvestResult<Option<String>> {
    if fork_event_id > 0 {
        return Ok(source.assigned_build_id.clone());
    }
    let policy = crate::build_routing::get_build_policy(conn, &source.queue_name).await?;
    Ok(policy.map(|policy| policy.resolve_assigned_build(new_exec_id)))
}

/// Load the source row `FOR SHARE` and apply the checks that need no history.
async fn load_fork_source(
    conn: &mut AsyncPgConnection,
    source_id: ExecutionId,
    request: &WorkflowForkRequest,
    registry: Option<&HandlerRegistry>,
) -> Result<WorkflowExecution, WorkflowForkError> {
    let source = harvest_workflow_executions::table
        .find(source_id.as_uuid())
        .for_share()
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .optional()?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {source_id}")))?;
    // A shard cutover can seal the source between the routing and this lock.
    // The seal is not the live run, so the fork would miss its later outcomes.
    // The refusal is retryable, and a retry follows the forwarding pointer.
    if is_migration_seal(&source.state) {
        return Err(HarvestError::ShardUnavailable {
            shard_id: source.migrated_to_shard.unwrap_or(source.shard_id),
            reason: format!(
                "workflow execution {source_id} was rebalanced onto another shard (state {}); \
                 this row is a forwarding seal, so retry the fork",
                source.state
            ),
        }
        .into());
    }
    // Issue #495: an erased source is refused in every effects mode. The
    // check reads the locked row, before any event is read.
    if crate::erase::execution_input_is_erased(&source.input) {
        return Err(WorkflowForkError::ErasedSource { exec_id: source_id });
    }
    // Erasure does not reach a fork, which is a new root. So a fork of a fork
    // of an erased run is refused too.
    if let Some(erased) = erased_fork_ancestor(conn, &source).await? {
        return Err(WorkflowForkError::ErasedSource { exec_id: erased });
    }
    if let Some(registry) = registry
        && !registry.workflows.contains_key(&source.workflow_name)
    {
        return Err(WorkflowForkError::WorkflowNotRegistered {
            workflow_name: source.workflow_name,
        });
    }
    if let (Some(input), Some(registry)) = (&request.input, registry) {
        check_input_override(registry, &source.workflow_name, input)?;
    }
    if let Some(registry) = registry {
        check_override_outputs(registry, &request.activity_overrides)?;
    }
    Ok(source)
}

/// The workflow id of the fork: the caller's choice, or a new derived id.
///
/// The source key routes by-id signals and updates to the real entity, so a
/// what-if fork must not take it over. A key that another run holds is
/// refused too.
async fn fork_workflow_id(
    conn: &mut AsyncPgConnection,
    source: &WorkflowExecution,
    request: &WorkflowForkRequest,
) -> Result<String, WorkflowForkError> {
    check_workflow_id(request.workflow_id.as_deref())?;
    let workflow_id = request.workflow_id.clone().unwrap_or_else(|| {
        let router = crate::shard::GLOBAL_SHARD_ROUTER
            .read()
            .ok()
            .and_then(|guard| guard.as_ref().cloned());
        derived_workflow_id(
            &source.workflow_name,
            &source.workflow_id,
            ShardId::new(source.shard_id),
            router.as_ref(),
        )
    });
    if workflow_id == source.workflow_id {
        return Err(WorkflowForkError::InvalidOverride {
            message: "a fork needs a workflow id other than the source id".to_string(),
        });
    }
    if workflow_id_in_use(conn, &source.workflow_name, &workflow_id).await? {
        return Err(WorkflowForkError::WorkflowIdInUse { workflow_id });
    }
    check_shards(conn, source, &workflow_id, request.workflow_id.is_some()).await?;
    Ok(workflow_id)
}

/// Apply the shard checks of a rerun (issue #777) to the fork.
///
/// The fork lands on the source shard, so that shard must accept new work.
/// The business-key index is shard-local. So a caller-chosen key is checked
/// on every readable shard, whatever shard it hashes to. Explicit placement
/// or a change of the writable set can leave a holder on another shard. A
/// shard that cannot be read fails closed. A derived key holds a new UUID, so
/// it needs no fan-out. With no process router, both checks pass, as for a
/// rerun.
async fn check_shards(
    conn: &mut AsyncPgConnection,
    source: &WorkflowExecution,
    workflow_id: &str,
    caller_chose_key: bool,
) -> Result<(), WorkflowForkError> {
    use crate::external_target_location::CrossShardOccupancy;

    let source_shard = ShardId::new(source.shard_id);
    let router = crate::shard::GLOBAL_SHARD_ROUTER
        .read()
        .ok()
        .and_then(|guard| guard.as_ref().cloned());
    if let Some(router) = &router
        && !router.is_writable(source_shard)
    {
        return Err(WorkflowForkError::ShardRefused {
            message: format!(
                "the source lives on shard {source_shard}, which is draining and takes no new run"
            ),
        });
    }
    let Some(expected) =
        router.map(|router| router.pick_for_new_workflow(&source.workflow_name, workflow_id))
    else {
        return Ok(());
    };
    if !caller_chose_key {
        return Ok(());
    }
    let occupancy = crate::execution::rerun_cross_shard_occupancy(
        conn,
        &source.workflow_name,
        workflow_id,
        source_shard,
    )
    .await;
    match occupancy {
        CrossShardOccupancy::Free => Ok(()),
        CrossShardOccupancy::Occupied { .. } => Err(WorkflowForkError::WorkflowIdInUse {
            workflow_id: workflow_id.to_string(),
        }),
        // No sharded pool is configured, so the source shard is the only
        // reachable one. Its own index check above covers it.
        CrossShardOccupancy::Indeterminate { uninspected }
            if uninspected.is_empty() && expected == source_shard =>
        {
            Ok(())
        }
        CrossShardOccupancy::Indeterminate { uninspected } => {
            let shards = uninspected
                .iter()
                .map(|u| format!("shard {} ({})", u.shard, u.reason))
                .collect::<Vec<_>>()
                .join(", ");
            Err(WorkflowForkError::ShardRefused {
                message: format!(
                    "workflow id '{workflow_id}' routes to shard {expected}, but these shards \
                     could not be checked for a run of the key: {shards}"
                ),
            })
        }
    }
}

/// The stored `input` and `memo` of the fork row.
///
/// A new input is encoded as a start encodes it. The fork is a new write, so a
/// kept input and the memo are encoded again, as for a reset (issue #2065).
fn fork_columns(
    codecs: &PayloadCodecs,
    source: &WorkflowExecution,
    request: &WorkflowForkRequest,
) -> HarvestResult<(Value, Option<Value>)> {
    let input = match &request.input {
        Some(input) => codecs.encode_column(input)?,
        None => codecs.recode_column_for_copy(&source.input)?,
    };
    Ok((
        input,
        codecs.recode_column_opt_for_copy(source.memo.as_ref())?,
    ))
}

/// Give the fork its own references to the source blobs that it names.
///
/// The fork shares the blobs of the source. Its own references keep them
/// alive after retention deletes the source. Only the rows that the fork
/// stores count, so a replaced input releases its blob. The blobs of a new
/// input, `input_refs`, are recorded in the same insert. A named blob that no
/// run references refuses the copy with `HistoryUnavailable`.
pub(crate) async fn share_payload_refs(
    conn: &mut AsyncPgConnection,
    (source_id, new_exec_id): (ExecutionId, ExecutionId),
    copied: &[Value],
    kept_input: Option<&Value>,
    prefix: &[WorkflowEvent],
    input_refs: &[crate::payload_store::OffloadedRef],
) -> HarvestResult<()> {
    let keys = shared_keys(copied, kept_input, prefix);
    let mut shared = refs_for_keys(conn, source_id, &keys).await?;
    shared.extend_from_slice(input_refs);
    // The new input has its own references. Any other key that no run
    // references can already be gone. The copy would then name a blob that
    // replay cannot read, so it is refused.
    if let Some(key) = keys
        .iter()
        .find(|key| !shared.iter().any(|blob| &blob.blob_key == *key))
    {
        return Err(HarvestError::HistoryUnavailable {
            exec_id: source_id,
            reason: format!("no run references payload blob {key}, so retention can delete it"),
        });
    }
    crate::store::insert_payload_refs(conn, new_exec_id, &shared).await
}

/// The references to `keys`, first from `source_id`, then from any other run.
///
/// A reset from before issue #2000 copied envelopes without references. Its
/// history then names blobs that only an ancestor references. A key that no
/// run references gets no reference.
pub(crate) async fn refs_for_keys(
    conn: &mut AsyncPgConnection,
    source_id: ExecutionId,
    keys: &std::collections::HashSet<String>,
) -> HarvestResult<Vec<crate::payload_store::OffloadedRef>> {
    let refs = crate::store::load_payload_refs(conn, source_id).await?;
    let mut found = refs_named_in(refs, keys);
    let missing = keys
        .iter()
        .filter(|key| !found.iter().any(|blob| &blob.blob_key == *key))
        .cloned()
        .collect::<Vec<_>>();
    found.extend(crate::store::load_payload_refs_for_keys(conn, &missing).await?);
    Ok(found)
}

/// The blob keys that the copied history names.
///
/// They are the offload envelopes in the stored rows, the kept input, and the
/// fan-out stored results in the decoded prefix. A result writer records a
/// reference, not an envelope. The reference is in a payload field, so a
/// codec can hide it in the stored row. The decoded event shows it.
fn shared_keys(
    copied: &[Value],
    kept_input: Option<&Value>,
    prefix: &[WorkflowEvent],
) -> std::collections::HashSet<String> {
    let mut keys = envelope_keys(copied);
    keys.extend(
        kept_input
            .and_then(crate::payload_store::extract_offload_ref)
            .map(|blob| blob.blob_key),
    );
    keys.extend(prefix.iter().filter_map(stored_result_key));
    keys
}

/// The blob key of a fan-out stored result that `event` records, if any.
fn stored_result_key(event: &WorkflowEvent) -> Option<String> {
    match event {
        WorkflowEvent::ActivityCompleted { output, .. } => {
            crate::fan_out::StoredResult::from_recorded_value(output).map(|stored| stored.key)
        }
        _ => None,
    }
}

/// The blob keys that the offload envelopes in the stored `rows` name.
pub(crate) fn envelope_keys<'a>(
    rows: impl IntoIterator<Item = &'a Value>,
) -> std::collections::HashSet<String> {
    rows.into_iter()
        .flat_map(crate::payload_store::refs_in_event_value)
        .map(|blob| blob.blob_key)
        .collect()
}

/// The references in `refs` whose blob key is in `keys`.
///
/// The keys come from parsed envelopes, so the match is exact. A text search
/// misses a key that JSON escapes. It also keeps a key that a longer key
/// contains.
pub(crate) fn refs_named_in(
    refs: Vec<crate::payload_store::OffloadedRef>,
    keys: &std::collections::HashSet<String>,
) -> Vec<crate::payload_store::OffloadedRef> {
    refs.into_iter()
        .filter(|blob| keys.contains(&blob.blob_key))
        .collect()
}

/// The marker and the override events that follow the carried prefix.
fn fork_tail(
    source_id: ExecutionId,
    fork_event_id: i64,
    request: &WorkflowForkRequest,
) -> Vec<WorkflowEvent> {
    let marker = WorkflowEvent::WorkflowForked {
        forked_from_exec_id: source_id,
        fork_event_id,
        effects: request.effects,
        reason: request.reason.clone(),
        operator_id: request.operator_id.clone(),
    };
    std::iter::once(marker)
        .chain(request.activity_overrides.iter().map(|o| {
            WorkflowEvent::ForkActivityResultOverridden {
                activity_name: o.activity_name.clone(),
                occurrence: o.occurrence,
                output: o.output.clone(),
            }
        }))
        .collect()
}

/// Most fork links that a lineage check follows.
const MAX_FORK_LINEAGE: usize = 64;

/// The states of an open fork, as a SQL list (issue #2122).
///
/// An open fork can still run. A `FAILED` fork is open too while a redrive
/// can reopen it. [`open_fork_sql!`] adds that case.
macro_rules! open_fork_states_sql {
    () => {
        "'RUNNING', 'PAUSED', 'MIGRATING', 'MIGRATED'"
    };
}
pub(crate) use open_fork_states_sql;

/// Whether the fork row `f` is open, as a SQL predicate (issue #2122).
///
/// A `FAILED` run with a dead letter is open. A redrive deletes the dead
/// letter and reopens the run in one commit, so each snapshot sees one of the
/// two open shapes. A `CALLBACK` dead letter redrives only a delivery.
/// Redrive matches that type in any case, so this check does too.
///
/// Retention and the `LiveFork` rebalance guard read this one predicate. So
/// both use one meaning of an open fork. It is a macro, so `concat!` can take
/// it.
macro_rules! open_fork_sql {
    () => {
        concat!(
            "(f.state IN (",
            crate::fork::open_fork_states_sql!(),
            ") OR (f.state = 'FAILED' AND EXISTS (SELECT 1 FROM harvest_dead_letters dl \
               WHERE dl.workflow_exec_id = f.id AND upper(dl.task_type) <> 'CALLBACK')))"
        )
    };
}
pub(crate) use open_fork_sql;

/// Most links from a stored fork row up to its lineage root, as SQL.
///
/// A new fork or reset reads at most [`MAX_FORK_LINEAGE`] ancestors of its
/// source. It then adds one link, so a stored lineage holds one link more.
/// Each walk over stored rows uses this bound (issue #2122).
macro_rules! max_stored_fork_links_sql {
    () => {
        "65"
    };
}
pub(crate) use max_stored_fork_links_sql;

/// The open forks that have `$1` in their fork lineage.
///
/// The walk goes down from `$1` through fork rows. It passes through a fork
/// in any state, because a closed fork can have open forks below it. Each
/// step probes the partial index `idx_harvest_we_fork_source`.
const OPEN_FORK_DESCENDANTS_SQL: &str = concat!(
    "WITH RECURSIVE descendant(id, depth) AS ( \
        SELECT f.id, 1 FROM harvest_workflow_executions f \
         WHERE f.start_source = 'fork' AND f.start_source_ref = $1 \
        UNION \
        SELECT f.id, d.depth + 1 FROM descendant d \
          JOIN harvest_workflow_executions f \
            ON f.start_source = 'fork' AND f.start_source_ref = d.id::text \
         WHERE d.depth < ",
    max_stored_fork_links_sql!(),
    " \
     ) SELECT f.id FROM descendant d \
         JOIN harvest_workflow_executions f ON f.id = d.id \
        WHERE ",
    open_fork_sql!()
);

/// Whether one fork in `$1` is recorded.
///
/// The last `WorkflowForked` marker of a fork sets its mode. A fork with no
/// marker, or a marker with no `effects` key, fails safe, as recorded.
const ANY_RECORDED_FORK_SQL: &str = "SELECT EXISTS ( \
        SELECT 1 FROM unnest($1::uuid[]) AS f(id) \
         WHERE (SELECT m.event_data -> 'data' ->> 'effects' FROM harvest_events m \
                 WHERE m.workflow_exec_id = f.id AND m.event_type = 'WorkflowForked' \
                 ORDER BY m.event_id DESC LIMIT 1) IS DISTINCT FROM 'live' \
     ) AS pinned";

#[derive(QueryableByName)]
struct ForkIdRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
}

#[derive(QueryableByName)]
struct PinnedRow {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    pinned: bool,
}

/// Whether an open recorded fork has `exec_id` in its fork lineage (issue
/// #2122). Retention keeps such a run.
///
/// A recorded fork reads its record source while it runs. A reset or a new
/// fork of it walks its whole lineage and refuses a gap. So each run in the
/// lineage stays until each such fork is closed. A live-mode fork reads no
/// source, so it keeps nothing.
///
/// The first query reads only execution rows. The marker query runs only
/// when an open fork exists. So a run with no fork never reads
/// `harvest_events`.
///
/// # Errors
///
/// Returns [`HarvestError`] when a read fails.
pub(crate) async fn is_pinned_by_recorded_fork(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<bool> {
    // The retention gate runs this read twice per candidate. The text is
    // constant, so it stays prepared.
    let open: Vec<Uuid> = diesel::sql_query(OPEN_FORK_DESCENDANTS_SQL)
        .bind::<diesel::sql_types::Text, _>(exec_id.to_string())
        .cache_prepared()
        .load::<ForkIdRow>(conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .map(|row| row.id)
        .collect();
    if open.is_empty() {
        return Ok(false);
    }
    Ok(diesel::sql_query(ANY_RECORDED_FORK_SQL)
        .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(open)
        .get_result::<PinnedRow>(conn)
        .await
        .map_err(database_error)?
        .pinned)
}

/// The first erased run in the fork lineage above `source`, if any.
///
/// It follows `start_source_ref` while the row is a fork. Each ancestor row
/// is read `FOR SHARE`, as the source is. So an erasure of an ancestor cannot
/// commit between this check and the fork.
///
/// # Errors
///
/// Returns [`WorkflowForkError::LineageGap`] when an ancestor no longer
/// exists, because retention can delete an erased run. Returns
/// [`WorkflowForkError::LineageTooDeep`] past [`MAX_FORK_LINEAGE`] links. The
/// walk fails closed in both cases.
pub(crate) async fn erased_fork_ancestor(
    conn: &mut AsyncPgConnection,
    source: &WorkflowExecution,
) -> Result<Option<ExecutionId>, WorkflowForkError> {
    let mut current = (is_fork(source), source.start_source_ref.clone());
    let mut child = ExecutionId::from_uuid(source.id);
    for _ in 0..MAX_FORK_LINEAGE {
        let (true, reference) = current else {
            return Ok(None);
        };
        // A fork always names its source by id. A missing or malformed
        // reference cannot prove the lineage clean, so the walk fails closed.
        let Some(parent) = reference.and_then(|parent| parent.parse::<Uuid>().ok()) else {
            return Err(WorkflowForkError::LineageMalformed { exec_id: child });
        };
        let row: Option<(Value, Option<String>, Option<String>, String)> =
            harvest_workflow_executions::table
                .find(parent)
                .for_share()
                .select((
                    harvest_workflow_executions::input,
                    harvest_workflow_executions::start_source,
                    harvest_workflow_executions_ext::start_source_ref,
                    harvest_workflow_executions::state,
                ))
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?;
        // Retention can delete an erased run. A missing link therefore cannot
        // prove that the lineage is clean, so the walk fails closed. A
        // migration seal is not the live run either. An erasure of the run on
        // its new shard leaves the seal as it was, so the walk fails closed.
        let Some((input, start_source, start_source_ref, _)) =
            row.filter(|(_, _, _, state)| !is_migration_seal(state))
        else {
            return Err(WorkflowForkError::LineageGap {
                exec_id: ExecutionId::from_uuid(parent),
            });
        };
        if crate::erase::execution_input_is_erased(&input) {
            return Ok(Some(ExecutionId::from_uuid(parent)));
        }
        child = ExecutionId::from_uuid(parent);
        current = (
            start_source.as_deref() == Some(StartSource::Fork.as_str()),
            start_source_ref,
        );
    }
    match current {
        (true, Some(_)) => Err(WorkflowForkError::LineageTooDeep {
            depth: MAX_FORK_LINEAGE,
        }),
        // The last ancestor is a fork that names no source, as above.
        (true, None) => Err(WorkflowForkError::LineageMalformed { exec_id: child }),
        (false, _) => Ok(None),
    }
}

/// Whether `state` marks a row that a shard migration sealed (issue #964).
/// The live run is on another shard.
fn is_migration_seal(state: &str) -> bool {
    matches!(state, "MIGRATED" | "MIGRATING")
}

/// Admit the fork as a fresh start. Return its tenant quota key and the
/// history byte limit of that quota.
///
/// A fork adds a runnable run beside its source, so it passes the same checks
/// as a start. First come the admission gate (issue #618) and load shedding
/// (issue #1794), in `GateMode::Check`. Then comes the tenant quota (issue
/// #946). The key resolves from the fork input under the current policy. A
/// kept input is decoded first. The key that the source stored can be stale
/// after a policy change, so it is not reused. The check runs under the key
/// lock, and the fork row stores the key. The history limit is checked after
/// the insert, by [`check_stored_history`].
async fn admit_fork(
    conn: &mut AsyncPgConnection,
    registry: Option<&HandlerRegistry>,
    source: &WorkflowExecution,
    request: &WorkflowForkRequest,
    codecs: &PayloadCodecs,
    new_exec_id: ExecutionId,
) -> HarvestResult<Option<(String, Option<u64>)>> {
    let name = source.workflow_name.as_str();
    crate::execution::admit_fresh_start(
        crate::admission_gate::GateMode::Check,
        None,
        name,
        &source.queue_name,
        source.shard_id,
        source.owner.as_deref(),
    )?;
    let policy = registry
        .and_then(|registry| registry.workflows.get(name))
        .and_then(|info| info.quota)
        .or_else(|| {
            crate::completion_trigger::GLOBAL_WORKFLOW_METADATA
                .read()
                .ok()
                .and_then(|lock| {
                    lock.as_ref()
                        .and_then(|map| map.get(name))
                        .and_then(|meta| meta.quota)
                })
        });
    let Some(policy) = policy else {
        return Ok(None);
    };
    // The operator override of the caps applies to the history check below
    // too (issue #2408).
    let policy = crate::run_defaults::current_quota_policy(name, policy);
    let key = match &request.input {
        Some(input) => crate::quota::resolve_quota_key(policy.key_expr, input),
        None => {
            crate::quota::resolve_quota_key(policy.key_expr, &codecs.decode_column(&source.input)?)
        }
    };
    let Some(key) = key else {
        return Ok(None);
    };
    if let Some(observed_bytes) = crate::quota::quota_key_over_cap(&key) {
        return Err(HarvestError::PayloadTooLarge {
            kind: crate::error::PayloadKind::QuotaKey,
            observed_bytes,
            cap_bytes: crate::quota::MAX_QUOTA_KEY_BYTES,
            workflow_type: name.to_string(),
            activity_name: None,
        });
    }
    crate::execution::enforce_quota_admission(
        conn,
        Some(policy),
        Some(&key),
        name,
        None,
        None,
        new_exec_id,
    )
    .await?;
    Ok(Some((key, policy.max_history_bytes)))
}

/// The stored size of the fork history, in the measures of the worker caps.
#[derive(diesel::QueryableByName)]
struct StoredHistory {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    events: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    bytes: i64,
}

/// Refuse a fork whose stored history reaches a history cap or quota.
///
/// The check runs after the insert, in the fork transaction. It reads the
/// stored rows with `pg_column_size`, the measure of the worker and of the
/// quota. So it is exact for compression, offloaded fields and row overhead.
/// A refusal rolls the whole fork back.
pub(crate) async fn check_stored_history(
    conn: &mut AsyncPgConnection,
    registry: Option<&HandlerRegistry>,
    workflow_name: &str,
    new_exec_id: ExecutionId,
    history_quota: Option<(&str, u64)>,
) -> Result<(), WorkflowForkError> {
    let stored: StoredHistory = diesel::sql_query(
        "SELECT count(*)::BIGINT AS events, \
                COALESCE(SUM(pg_column_size(event_data)), 0)::BIGINT AS bytes \
           FROM harvest_events WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(new_exec_id.as_uuid())
    .get_result(conn)
    .await?;
    let bytes = u64::try_from(stored.bytes).unwrap_or(0);
    if let Some(registry) = registry {
        let events = u64::try_from(stored.events).unwrap_or(0);
        check_history_caps(registry.history_policy(), events, bytes)?;
    }
    if let Some((key, limit)) = history_quota {
        let usage = crate::quota::load_quota_usage_excluding(
            conn,
            workflow_name,
            key,
            &[new_exec_id.as_uuid()],
        )
        .await?;
        let current = u64::try_from(usage.history_bytes).unwrap_or(0);
        if current.saturating_add(bytes) > limit {
            return Err(HarvestError::QuotaExceeded {
                workflow_name: workflow_name.to_string(),
                key: key.to_string(),
                resource: crate::quota::QuotaResource::HistoryBytes,
                limit,
                current,
            }
            .into());
        }
    }
    Ok(())
}

/// Refuse a fork history that reaches a worker history cap.
///
/// The worker fails a run when its history count or its stored bytes reach a
/// cap. A fork at the cap could not run one workflow task.
fn check_history_caps(
    policy: crate::context::WorkflowHistoryPolicy,
    events: u64,
    bytes: u64,
) -> Result<(), WorkflowForkError> {
    let breach = |measure, observed, cap: Option<u64>| {
        cap.filter(|cap| observed >= *cap)
            .map(|cap| WorkflowForkError::HistoryCapReached {
                measure,
                observed,
                cap,
            })
    };
    breach("events", events, policy.event_hard_cap())
        .or_else(|| breach("bytes", bytes, policy.byte_hard_cap()))
        .map_or(Ok(()), Err)
}

/// Apply the start checks of the workflow type to an input override.
///
/// It checks the published input schema (issue #373) and the input byte cap
/// (issue #252), as a start and a rerun do.
fn check_input_override(
    registry: &HandlerRegistry,
    workflow_name: &str,
    input: &Value,
) -> Result<(), WorkflowForkError> {
    let info = registry.workflows.get(workflow_name);
    if let Some(info) = info
        && let Err(violations) = info.validate_input(input)
    {
        let detail = violations
            .iter()
            .map(|violation| {
                violation.field_path.as_ref().map_or_else(
                    || violation.message.clone(),
                    |path| format!("{path}: {}", violation.message),
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        return Err(WorkflowForkError::InvalidOverride {
            message: format!("the input fails the workflow input schema: {detail}"),
        });
    }
    let cap = info
        .and_then(|info| info.max_input_bytes)
        .map_or(registry.max_workflow_input_bytes, |own| {
            own.max(registry.max_workflow_input_bytes)
        });
    let observed = serde_json::to_vec(input).map_or(0, |bytes| bytes.len() as u64);
    if cap > 0 && observed > cap {
        return Err(WorkflowForkError::InvalidOverride {
            message: format!("the input has {observed} bytes, over the cap of {cap}"),
        });
    }
    Ok(())
}

/// Apply the result byte cap of each named activity to its override output.
///
/// A real result passes the same cap (issue #252), so an override cannot
/// bypass the payload guard of the deployment. An output that the offloader
/// stores out of line is exempt, as for a real result.
fn check_override_outputs(
    registry: &HandlerRegistry,
    overrides: &[ForkActivityOverride],
) -> Result<(), WorkflowForkError> {
    for item in overrides {
        let cap = registry.activity_result_cap(&item.activity_name);
        let observed = serde_json::to_vec(&item.output).map_or(0, |bytes| bytes.len() as u64);
        // The offloader stores a large output as a small envelope. The worker
        // exempts a real result for the same reason.
        let offload_applies = registry
            .payload_offloader()
            .is_some_and(|offloader| observed > offloader.threshold());
        if cap > 0 && observed > cap && !offload_applies {
            return Err(WorkflowForkError::InvalidOverride {
                message: format!(
                    "the output of '{}' occurrence {} has {observed} bytes, over the cap of {cap}",
                    item.activity_name, item.occurrence
                ),
            });
        }
    }
    Ok(())
}

fn decode_rows(rows: &[HarvestEvent], codecs: &PayloadCodecs) -> HarvestResult<Vec<WorkflowEvent>> {
    rows.iter()
        .map(|row| codecs.decode_event(row.event_data.clone()))
        .collect()
}

/// A new workflow id for a fork, derived from the id of its source.
///
/// The fork row lives on the shard of its source. A later start that reuses
/// the returned id routes by hash. If the id hashed to another shard, that
/// start would miss the fork and make a second active run under the same
/// id. So the suffix is drawn again until the id hashes to the source shard,
/// as for an auto-generated id on a pinned start (issue #697).
///
/// Unpinned placement never picks a drained or reserved shard, so no draw
/// can reach one. The loop then keeps the first id. The cap is a backstop
/// only: with `N` shards, a draw succeeds after about `N` tries.
fn derived_workflow_id(
    workflow_name: &str,
    source_id: &str,
    source_shard: ShardId,
    router: Option<&crate::shard::ShardRouter>,
) -> String {
    const MINT_CAP: u32 = 10_000;
    let draw = || format!("{source_id}-fork-{}", Uuid::new_v4().simple());
    let mut workflow_id = draw();
    let Some(router) = router.filter(|router| router.accepts_unpinned(source_shard)) else {
        return workflow_id;
    };
    let mut attempts = 0u32;
    while router.pick_for_new_workflow(workflow_name, &workflow_id) != source_shard {
        attempts += 1;
        if attempts > MINT_CAP {
            tracing::warn!(
                workflow_name,
                shard = %source_shard,
                "could not derive a fork workflow id on the source shard; using the last draw"
            );
            break;
        }
        workflow_id = draw();
    }
    workflow_id
}

/// Refuse an explicit blank workflow id.
///
/// The start and rerun routes refuse an empty id too (issue #1353). The by-id
/// routes cannot address an empty id. A nonblank id is kept verbatim. An
/// omitted id still derives a new one.
fn check_workflow_id(workflow_id: Option<&str>) -> Result<(), WorkflowForkError> {
    if workflow_id.is_some_and(|id| id.trim().is_empty()) {
        return Err(WorkflowForkError::InvalidOverride {
            message: "workflow_id must not be empty; omit it to derive one".to_string(),
        });
    }
    Ok(())
}

/// Map a logical fork point that cannot resolve to a fork error.
fn skip_reason_to_error(reason: ResetSkipReason) -> WorkflowForkError {
    let message = match reason {
        ResetSkipReason::ContinueAsNew => return WorkflowForkError::ContinueAsNew,
        ResetSkipReason::NoMatchingActivity { activity_name } => {
            format!("no ActivityScheduled event found for activity '{activity_name}'")
        }
        ResetSkipReason::EmptyHistory => "execution has no recorded history".to_string(),
        other => format!("the fork point cannot resolve: {other:?}"),
    };
    WorkflowForkError::InvalidPoint(ResetInvalidPoint {
        message,
        reset_to_event_id: -1,
        last_event_id: -1,
        unresolved_side_effects: Vec::new(),
        nearest_valid_before: None,
        nearest_valid_after: None,
    })
}

/// Whether a run of `workflow_name` holds the key `workflow_id`.
///
/// It mirrors the partial unique index
/// `harvest_we_workflow_name_workflow_id_active_key`. A run holds the key
/// unless it continued as new, was terminated or is a migration seal. The
/// insert also maps a unique violation, which covers a concurrent start.
async fn workflow_id_in_use(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<bool> {
    diesel::select(diesel::dsl::exists(
        harvest_workflow_executions::table
            .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
            .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
            .filter(harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]))
            .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null()),
    ))
    .get_result(conn)
    .await
    .map_err(database_error)
}

/// Insert the carried prefix as new rows of the fork.
///
/// The rows keep their stored bytes. An input override replaces only the
/// stored `data.input` of the `WorkflowStarted` row. That row is the whole
/// prefix at fork point `0`. The function returns the stored rows, so the
/// caller can find the blob keys that they name.
///
/// The insert runs in chunks. One statement for a long prefix exceeds the
/// bind-parameter limit of Postgres.
async fn copy_prefix(
    conn: &mut AsyncPgConnection,
    new_exec_id: ExecutionId,
    rows: &[HarvestEvent],
    fork_event_id: i64,
    start_input: Option<&Value>,
) -> HarvestResult<Vec<Value>> {
    let mut copied = Vec::new();
    for row in rows {
        if i64::from(row.event_id) > fork_event_id {
            break;
        }
        let event_data = match start_input {
            Some(input) if row.event_type == "WorkflowStarted" => {
                with_start_input(&row.event_data, input)
            }
            _ => row.event_data.clone(),
        };
        copied.push(NewForkEvent {
            workflow_exec_id: new_exec_id.as_uuid(),
            event_id: row.event_id,
            event_type: row.event_type.clone(),
            event_data,
        });
    }
    for chunk in copied.chunks(COPY_CHUNK_ROWS) {
        diesel::insert_into(harvest_events::table)
            .values(chunk)
            .execute(conn)
            .await
            .map_err(database_error)?;
    }
    Ok(copied.into_iter().map(|row| row.event_data).collect())
}

/// Rows per insert of the carried prefix. Each row binds four parameters, so
/// one chunk stays far below the limit of 65,535.
const COPY_CHUNK_ROWS: usize = 1_000;

/// The stored start row with `input` as its `data.input`.
///
/// The other fields keep their stored bytes. So an offloaded
/// `last_completion_result` stays an envelope and does not become a payload.
fn with_start_input(stored: &Value, input: &Value) -> Value {
    let mut row = stored.clone();
    if let Some(data) = row.get_mut("data").and_then(Value::as_object_mut) {
        data.insert("input".to_string(), input.clone());
    }
    row
}

/// The stored form of a new start input, and the blobs that it uploaded.
///
/// The input is encoded as the `WorkflowStarted` event encodes it. Then it is
/// offloaded as an appended event field is. Only the input goes through the
/// offloader, because the other start fields keep their stored bytes.
async fn stored_start_input(
    events: &[WorkflowEvent],
    input: &Value,
    codecs: &PayloadCodecs,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
) -> HarvestResult<(Value, Vec<crate::payload_store::OffloadedRef>)> {
    let mut started = events
        .iter()
        .find(|event| matches!(event, WorkflowEvent::WorkflowStarted { .. }))
        .cloned()
        .ok_or_else(|| HarvestError::Database("the source has no WorkflowStarted".to_string()))?;
    if let WorkflowEvent::WorkflowStarted { input: field, .. } = &mut started {
        field.clone_from(input);
    }
    let mut encoded = codecs.encode_event_owned(started)?;
    let input = encoded
        .pointer_mut("/data/input")
        .map_or(Value::Null, Value::take);
    let mut only_input = serde_json::json!({ "data": { "input": input } });
    let refs = match offloader {
        Some(offloader) => offloader.offload_event_value(&mut only_input).await?,
        None => Vec::new(),
    };
    let stored = only_input
        .pointer_mut("/data/input")
        .map_or(Value::Null, Value::take);
    Ok((stored, refs))
}

#[derive(Insertable)]
#[diesel(table_name = harvest_events)]
struct NewForkEvent {
    workflow_exec_id: Uuid,
    event_id: i32,
    event_type: String,
    event_data: Value,
}

/// Effects that recorded mode cannot serve, as event type names.
///
/// A `MutexGranted` marks a mutex acquire, which recorded mode fails.
const UNSERVABLE_EVENTS: [&str; 7] = [
    "MutexGranted",
    "LocalActivityScheduled",
    "ChildWorkflowStarted",
    "ChildWorkflowSpawnedDetached",
    "ActivityAwaitingExternal",
    "ExternalSignalRequested",
    "ExternalCancelRequested",
];

/// Check a fork point and the request against the source history.
///
/// # Errors
///
/// Returns [`WorkflowForkError`] when the fork cannot start at `fork_event_id`.
pub fn validate_fork(
    events: &[WorkflowEvent],
    fork_event_id: i64,
    request: &WorkflowForkRequest,
) -> Result<ResetPlan, WorkflowForkError> {
    if events
        .iter()
        .any(|event| matches!(event, WorkflowEvent::WorkflowContinuedAsNew { .. }))
    {
        return Err(WorkflowForkError::ContinueAsNew);
    }
    let plan = crate::reset::validate_reset_point(events, fork_event_id)?;
    let prefix = &events[..plan.events_carried_over];

    // A carried terminal event ends the fork at once on replay.
    if let Some(terminal) = prefix.iter().position(WorkflowEvent::is_terminal_lifecycle) {
        let terminal_id = event_id_of(terminal);
        let nearest_valid_before = terminal.checked_sub(1).and_then(|before| {
            match crate::reset::validate_reset_point(events, event_id_of(before)) {
                Ok(_) => Some(event_id_of(before)),
                Err(invalid) => invalid.nearest_valid_before,
            }
        });
        return Err(WorkflowForkError::InvalidPoint(ResetInvalidPoint {
            message: format!(
                "event {terminal_id} ends the run; fork at or before event {}",
                terminal_id - 1
            ),
            reset_to_event_id: fork_event_id,
            last_event_id: event_id_of(events.len().saturating_sub(1)),
            unresolved_side_effects: Vec::new(),
            nearest_valid_before,
            nearest_valid_after: None,
        }));
    }

    // No `MutexReleased` event exists, so a carried grant may still be held.
    if let Some((index, key)) = prefix
        .iter()
        .enumerate()
        .find_map(|(index, event)| match event {
            WorkflowEvent::MutexGranted { key, .. } => Some((index, key)),
            _ => None,
        })
    {
        return Err(WorkflowForkError::CarriedMutex {
            key: key.clone(),
            event_id: event_id_of(index),
        });
    }

    // The carried prefix replays against the fork input, so only an empty
    // decision history can take a new input.
    if request.input.is_some() && fork_event_id != 0 {
        return Err(WorkflowForkError::InvalidOverride {
            message: format!("an input override needs fork point 0, not {fork_event_id}"),
        });
    }

    validate_overrides(prefix, &request.activity_overrides)?;

    if request.effects == ForkEffects::Recorded
        && let Some((index, event)) = events
            .iter()
            .enumerate()
            .skip(prefix.len())
            .find(|(_, event)| UNSERVABLE_EVENTS.contains(&event.type_name()))
    {
        return Err(WorkflowForkError::UnservableEffect {
            kind: event.type_name().to_string(),
            event_id: event_id_of(index),
        });
    }
    Ok(plan)
}

/// The most activity overrides that one fork request can set.
///
/// The fork appends one event per override in one insert. The cap keeps that
/// insert below the bind-parameter limit of Postgres.
pub const MAX_ACTIVITY_OVERRIDES: usize = 1_000;

fn validate_overrides(
    prefix: &[WorkflowEvent],
    overrides: &[ForkActivityOverride],
) -> Result<(), WorkflowForkError> {
    if overrides.len() > MAX_ACTIVITY_OVERRIDES {
        return Err(WorkflowForkError::InvalidOverride {
            message: format!(
                "{} activity overrides; the limit is {MAX_ACTIVITY_OVERRIDES}",
                overrides.len()
            ),
        });
    }
    let mut carried = HashMap::<&str, u32>::new();
    for event in prefix {
        if let WorkflowEvent::ActivityScheduled { name, .. } = event {
            *carried.entry(name.as_str()).or_default() += 1;
        }
    }
    let mut seen = HashSet::new();
    for item in overrides {
        let name = item.activity_name.as_str();
        let message = if name.trim().is_empty() {
            Some("activity_name is empty".to_string())
        } else if item.occurrence == 0 {
            Some(format!("occurrence of '{name}' is 1-based, not 0"))
        } else if !seen.insert((name, item.occurrence)) {
            Some(format!(
                "'{name}' occurrence {} is set twice",
                item.occurrence
            ))
        } else if item.occurrence <= carried.get(name).copied().unwrap_or(0) {
            Some(format!(
                "'{name}' occurrence {} is in the carried history; fork before it",
                item.occurrence
            ))
        } else {
            None
        };
        if let Some(message) = message {
            return Err(WorkflowForkError::InvalidOverride { message });
        }
    }
    Ok(())
}

fn event_id_of(index: usize) -> i64 {
    i64::try_from(index).unwrap_or(i64::MAX)
}

/// The first command in `commands` that recorded mode cannot serve.
///
/// Returns the command name. A recorded fork fails before such a command
/// runs. The match has no catch-all, so a new command kind needs a decision.
#[must_use]
pub fn live_effect_refusal(commands: &[WorkflowCommand]) -> Option<&'static str> {
    commands.iter().find_map(|command| match command {
        WorkflowCommand::RunLocalActivity { .. } => Some("RunLocalActivity"),
        WorkflowCommand::StartChildWorkflow { .. } => Some("StartChildWorkflow"),
        WorkflowCommand::SpawnDetachedChildWorkflow { .. } => Some("SpawnDetachedChildWorkflow"),
        WorkflowCommand::ScheduleExternalActivity { .. } => Some("ScheduleExternalActivity"),
        WorkflowCommand::SignalExternalWorkflow { .. } => Some("SignalExternalWorkflow"),
        WorkflowCommand::RequestCancelExternalWorkflow { .. } => {
            Some("RequestCancelExternalWorkflow")
        }
        // A successor run holds no fork marker, so it would run live.
        WorkflowCommand::ContinueAsNew { .. } => Some("ContinueAsNew"),
        // A production mutex key is shared with live runs. A what-if fork
        // must not block them.
        WorkflowCommand::AcquireMutex { .. } => Some("AcquireMutex"),
        // A remote activity is served from the record at schedule time.
        WorkflowCommand::ScheduleActivity { .. }
        | WorkflowCommand::WaitForActivity { .. }
        | WorkflowCommand::StartTimer { .. }
        | WorkflowCommand::RecordMarker { .. }
        | WorkflowCommand::RecordSideEffect { .. }
        | WorkflowCommand::WaitForSignal { .. }
        | WorkflowCommand::Complete { .. }
        | WorkflowCommand::Fail { .. }
        | WorkflowCommand::RecordUpdateResult { .. }
        | WorkflowCommand::UpsertSearchAttributes { .. }
        | WorkflowCommand::SetCurrentDetails { .. }
        | WorkflowCommand::PublishProgress { .. }
        | WorkflowCommand::PublishDurableProgress { .. }
        | WorkflowCommand::RecordLog { .. }
        | WorkflowCommand::AwaitExternalWorkflow { .. }
        | WorkflowCommand::CancelRaceLosers { .. }
        | WorkflowCommand::ArmTimer { .. }
        | WorkflowCommand::CancelTimer { .. }
        | WorkflowCommand::ReleaseMutex { .. } => None,
    })
}

/// The effect in one decision `outcome` that recorded mode cannot serve.
///
/// A suspended decision carries its commands in `outcome`. Any other outcome
/// carries them in `pending`. A continue-as-new outcome is itself refused.
#[must_use]
pub fn recorded_outcome_refusal(
    outcome: &crate::executor::WorkflowOutcome,
    pending: &[WorkflowCommand],
) -> Option<&'static str> {
    match outcome {
        crate::executor::WorkflowOutcome::ContinuedAsNew { .. } => Some("ContinueAsNew"),
        crate::executor::WorkflowOutcome::Suspended { commands } => live_effect_refusal(commands),
        _ => live_effect_refusal(pending),
    }
}

/// Whether `execution` is a fork of issue #2000. A cheap in-memory check.
///
/// A reset of a fork keeps `start_source = fork`, so it stays a fork.
#[must_use]
pub fn is_fork(execution: &WorkflowExecution) -> bool {
    execution.start_source.as_deref() == Some(StartSource::Fork.as_str())
}

/// The source and the effects mode of the fork whose history is `events`.
///
/// The *last* marker counts. A fork of a fork carries the marker of its
/// source in its prefix, and its own marker comes after that one.
#[must_use]
pub fn fork_marker(events: &[WorkflowEvent]) -> Option<(ExecutionId, ForkEffects)> {
    events.iter().rev().find_map(|event| match event {
        WorkflowEvent::WorkflowForked {
            forked_from_exec_id,
            effects,
            ..
        } => Some((*forked_from_exec_id, *effects)),
        _ => None,
    })
}

/// Whether a run with fork provenance runs in recorded mode.
///
/// A fork row with no marker fails safe, as recorded. That happens for a
/// reset of a fork at a point before the marker.
#[must_use]
pub fn history_is_recorded_fork(execution: &WorkflowExecution, events: &[WorkflowEvent]) -> bool {
    is_fork(execution)
        && fork_marker(events).is_none_or(|(_, effects)| effects == ForkEffects::Recorded)
}

/// Whether `execution` is a recorded fork. A recorded fork sends no
/// completion callback and fires no completion trigger.
///
/// It reads the marker only for a fork, so another run costs no query.
///
/// # Errors
///
/// Returns [`HarvestError`] when the read fails.
pub async fn is_recorded_fork(
    conn: &mut AsyncPgConnection,
    execution: &WorkflowExecution,
) -> HarvestResult<bool> {
    Ok(stored_fork_effects(conn, execution)
        .await?
        .is_some_and(|effects| effects == ForkEffects::Recorded))
}

/// Whether the terminal path of `execution` skips its completion callbacks
/// and completion triggers (issues #2000 and #2378).
///
/// A recorded fork and a quiet live fork skip them. Another run sends them.
///
/// # Errors
///
/// Returns [`HarvestError`] when the read fails.
pub async fn skips_completion_effects(
    conn: &mut AsyncPgConnection,
    execution: &WorkflowExecution,
) -> HarvestResult<bool> {
    Ok(stored_fork_effects(conn, execution)
        .await?
        .is_some_and(|effects| !effects.notifies_completion()))
}

/// The effects mode of the fork `execution`, or `None` for a run that is not
/// a fork. A fork with no readable marker fails safe, as recorded.
///
/// It reads the marker only for a fork, so another run costs no query.
async fn stored_fork_effects(
    conn: &mut AsyncPgConnection,
    execution: &WorkflowExecution,
) -> HarvestResult<Option<ForkEffects>> {
    if !is_fork(execution) {
        return Ok(None);
    }
    let marker: Option<Value> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(execution.id))
        .filter(harvest_events::event_type.eq("WorkflowForked"))
        .order(harvest_events::event_id.desc())
        .select(harvest_events::event_data)
        .first(conn)
        .await
        .optional()
        .map_err(database_error)?;
    // A fork row with no readable marker fails safe, as recorded.
    Ok(Some(
        marker
            .and_then(|value| serde_json::from_value::<WorkflowEvent>(value).ok())
            .and_then(|event| fork_marker(std::slice::from_ref(&event)))
            .map_or(ForkEffects::Recorded, |(_, effects)| effects),
    ))
}

/// What a fork does with one activity that it just scheduled.
#[derive(Debug, Clone)]
pub enum ForkResolution {
    /// The activity runs as usual.
    Run,
    /// The fork appends this terminal event. No worker runs the activity.
    Serve(WorkflowEvent),
    /// The activity stays pending and never runs. The source cancelled it as
    /// a race loser, so a sibling branch wins again.
    Hold,
}

/// Resolve the fork activity `activity_id`. The caller knows the run is a fork.
///
/// The order is: a caller override, then (in recorded mode) the source
/// record with the same name, occurrence and input, then a non-retryable
/// [`ERROR_TYPE_FORK_EFFECT_UNAVAILABLE`] failure. A live fork runs an
/// activity with no override. An activity with an outcome runs as usual.
#[must_use]
pub fn resolve_activity(
    fork_events: &[WorkflowEvent],
    source_events: &[WorkflowEvent],
    activity_id: ActivityExecId,
) -> ForkResolution {
    if fork_events
        .iter()
        .any(|event| terminal_activity_id(event) == Some(activity_id))
    {
        return ForkResolution::Run;
    }
    let Some((name, occurrence, input)) = scheduled_occurrence(fork_events, |id| id == activity_id)
    else {
        return ForkResolution::Run;
    };
    if let Some(output) = override_for(fork_events, name, occurrence) {
        return ForkResolution::Serve(WorkflowEvent::ActivityCompleted {
            activity_id,
            output: output.clone(),
        });
    }
    let effects = fork_marker(fork_events).map_or(ForkEffects::Recorded, |(_, effects)| effects);
    if effects.is_live() {
        return ForkResolution::Run;
    }
    match recorded_terminal(source_events, name, occurrence, input) {
        Some(event) if is_race_loser(event) => ForkResolution::Hold,
        Some(event) if !is_synthetic(source_events, event) => {
            ForkResolution::Serve(rebind(event, activity_id))
        }
        _ => ForkResolution::Serve(unavailable(activity_id, name, occurrence)),
    }
}

/// Settle the race losers of one scheduling batch.
///
/// A held loser waits for its race to cancel it again. That needs the winner
/// of that race to wake the workflow. So a loser is held only when the fork
/// repeats the source race and its winner. Otherwise nothing would cancel the
/// loser, so it fails closed as unavailable. See [`held_for_its_winner`].
#[must_use]
pub fn settle_holds(
    fork_events: &[WorkflowEvent],
    source_events: &[WorkflowEvent],
    batch: Vec<(ActivityExecId, ForkResolution)>,
) -> Vec<(ActivityExecId, ForkResolution)> {
    let served = batch
        .iter()
        .filter(|(_, resolution)| matches!(resolution, ForkResolution::Serve(_)))
        .map(|(id, _)| *id)
        .collect::<HashSet<_>>();
    // Only a held loser reads the index, so a batch with no hold never builds it.
    let mut index = None;
    batch
        .into_iter()
        .map(|(id, resolution)| {
            if !matches!(resolution, ForkResolution::Hold) {
                return (id, resolution);
            }
            let index = index.get_or_insert_with(|| HoldIndex::of(fork_events, source_events));
            if held_for_its_winner(fork_events, source_events, index, id, &served) {
                return (id, resolution);
            }
            let settled = index
                .scheduled
                .in_fork(id)
                .map_or(ForkResolution::Hold, |(_, name, occurrence)| {
                    ForkResolution::Serve(unavailable(id, name, occurrence))
                });
            (id, settled)
        })
        .collect()
}

/// The indexes and memos that one [`settle_holds`] batch shares across its
/// held losers.
///
/// Every held loser of a race asks the same questions about the same
/// decision. Each answer is computed once per batch, so a batch of K losers
/// costs O(N + K) lookups, not O(K × N) scans.
struct HoldIndex<'a> {
    terminals: SourceTerminals,
    scheduled: ScheduledPositions<'a>,
    decisions: DecisionVerdicts,
    outcomes: RaceOutcomes,
    source_runs: DecisionRuns,
    fork_runs: DecisionRuns,
    /// Whether the fork timer started at each index has ended, by that index.
    timers_ended: HashMap<usize, bool>,
}

impl<'a> HoldIndex<'a> {
    fn of(fork_events: &'a [WorkflowEvent], source_events: &'a [WorkflowEvent]) -> Self {
        Self {
            terminals: SourceTerminals::of(source_events),
            scheduled: ScheduledPositions::of(fork_events, source_events),
            decisions: DecisionVerdicts::default(),
            outcomes: RaceOutcomes::default(),
            source_runs: DecisionRuns::default(),
            fork_runs: DecisionRuns::default(),
            timers_ended: HashMap::new(),
        }
    }
}

/// Whether the fork repeats the source race that `id` lost, and its winner
/// will wake the fork.
///
/// The fork decision must schedule the same commands as the source decision,
/// in the same order. Then each source branch maps to the fork command at the
/// same position. An override can change the code path, so a different
/// decision does not repeat the race. The source winner must be provable, see
/// [`source_race_winner`]. An activity winner must be served in this batch. A
/// timer winner must still be pending in the fork.
fn held_for_its_winner(
    fork_events: &[WorkflowEvent],
    source_events: &[WorkflowEvent],
    index: &mut HoldIndex<'_>,
    id: ActivityExecId,
    served: &HashSet<ActivityExecId>,
) -> bool {
    let Some((fork_index, name, occurrence)) = index.scheduled.in_fork(id) else {
        return false;
    };
    let Some(source_index) = index.scheduled.in_source(name, occurrence) else {
        return false;
    };
    let source_batch = index.source_runs.of(source_events, source_index);
    let fork_batch = index.fork_runs.of(fork_events, fork_index);
    let same_decision = source_batch.len() == fork_batch.len()
        && source_index - source_batch.start == fork_index - fork_batch.start
        && index.decisions.same_commands(
            &source_events[source_batch.clone()],
            source_batch.start,
            &fork_events[fork_batch.clone()],
            fork_batch.start,
        );
    if !same_decision {
        return false;
    }
    let Some(winner) = source_race_winner(
        source_events,
        &index.terminals,
        &mut index.outcomes,
        source_batch.clone(),
        source_index,
    ) else {
        return false;
    };
    let fork_winner = fork_batch.start + (winner - source_batch.start);
    match &fork_events[fork_winner] {
        WorkflowEvent::ActivityScheduled { activity_id, .. } => served.contains(activity_id),
        WorkflowEvent::TimerStarted { timer_id, .. } => !*index
            .timers_ended
            .entry(fork_winner)
            .or_insert_with(|| timer_ended(fork_events, fork_winner, timer_id)),
        _ => false,
    }
}

/// The [`decision_siblings`] runs of one history that a batch has found.
///
/// Every held loser of a race sits in the same run. Without the memo, each of
/// K losers walks its run of K commands again, so a batch costs K × K steps.
#[derive(Default)]
struct DecisionRuns {
    /// The end of each run found so far, keyed by its start.
    by_start: BTreeMap<usize, usize>,
}

impl DecisionRuns {
    /// The run of command events that holds the command at `index`.
    ///
    /// Maximal runs do not overlap. So the run with the last start at or
    /// before `index` holds `index` when its end is past `index`.
    fn of(&mut self, events: &[WorkflowEvent], index: usize) -> std::ops::Range<usize> {
        if let Some((&start, &end)) = self.by_start.range(..=index).next_back()
            && index < end
        {
            return start..end;
        }
        let run = decision_siblings(events, index);
        self.by_start.insert(run.start, run.end);
        run
    }
}

/// The command comparison of each decision pair that one batch has checked.
///
/// Every held loser of a race sits in the same decision. Without the memo,
/// each of K losers compares the K commands again, so a batch costs K × K
/// input comparisons. With it, each decision pair costs one comparison.
#[derive(Default)]
struct DecisionVerdicts {
    /// The verdict, keyed by the start of the source run and of the fork run.
    by_start: HashMap<(usize, usize), bool>,
}

impl DecisionVerdicts {
    /// Whether the two runs schedule the same commands, in the same order.
    ///
    /// [`decision_siblings`] returns a maximal run of commands, so its start
    /// fixes its end. The start pair is therefore a complete key.
    fn same_commands(
        &mut self,
        source: &[WorkflowEvent],
        source_start: usize,
        fork: &[WorkflowEvent],
        fork_start: usize,
    ) -> bool {
        *self
            .by_start
            .entry((source_start, fork_start))
            .or_insert_with(|| {
                source
                    .iter()
                    .zip(fork)
                    .all(|(source, fork)| same_command(source, fork))
            })
    }
}

/// Whether two command events schedule the same work: the same activity name
/// and input, or the same timer id and duration.
fn same_command(source: &WorkflowEvent, fork: &WorkflowEvent) -> bool {
    match (source, fork) {
        (
            WorkflowEvent::ActivityScheduled {
                name: a, input: x, ..
            },
            WorkflowEvent::ActivityScheduled {
                name: b, input: y, ..
            },
        ) => a == b && x == y,
        (
            WorkflowEvent::TimerStarted {
                timer_id: a,
                duration_secs: x,
            },
            WorkflowEvent::TimerStarted {
                timer_id: b,
                duration_secs: y,
            },
        ) => a == b && x == y,
        _ => false,
    }
}

/// Whether the timer that `events[started]` started has fired or been
/// cancelled. Only later events count, so an earlier timer with the same id
/// does not.
fn timer_ended(events: &[WorkflowEvent], started: usize, timer_id: &crate::types::TimerId) -> bool {
    events[started + 1..].iter().any(|event| match event {
        WorkflowEvent::TimerFired { timer_id: done }
        | WorkflowEvent::TimerCancelled { timer_id: done } => done == timer_id,
        _ => false,
    })
}

/// The index of the `occurrence`-th `ActivityScheduled` event named `name`.
///
/// [`ScheduledPositions`] answers this in production. This scan is the
/// reference that its test checks it against.
#[cfg(test)]
fn nth_scheduled(events: &[WorkflowEvent], name: &str, occurrence: u32) -> Option<usize> {
    let mut seen = 0_u32;
    events.iter().position(|event| {
        let WorkflowEvent::ActivityScheduled {
            name: scheduled, ..
        } = event
        else {
            return false;
        };
        if scheduled != name {
            return false;
        }
        seen += 1;
        seen == occurrence
    })
}

/// The indices of the run of command events that holds `index`.
///
/// One decision appends its scheduled activities and started timers next to
/// each other.
fn decision_siblings(events: &[WorkflowEvent], index: usize) -> std::ops::Range<usize> {
    let is_command = |event: &WorkflowEvent| {
        matches!(
            event,
            WorkflowEvent::ActivityScheduled { .. } | WorkflowEvent::TimerStarted { .. }
        )
    };
    let start = events[..index]
        .iter()
        .rposition(|event| !is_command(event))
        .map_or(0, |before| before + 1);
    let end = events[index..]
        .iter()
        .position(|event| !is_command(event))
        .map_or(events.len(), |after| index + after);
    start..end
}

/// The source index of the provable winner of the race that the source loser
/// at `index` lost. `siblings` is the [`decision_siblings`] run of `index`.
///
/// A race schedules its branches in one decision. The source cancels a loser
/// only after a branch resolves. So the winner is a sibling whose outcome
/// comes before the loser terminal. A sibling of an enclosing join can also
/// resolve in that window. With more than one such sibling, the winner is not
/// provable, and the result is `None`.
fn source_race_winner(
    source_events: &[WorkflowEvent],
    terminals: &SourceTerminals,
    outcomes: &mut RaceOutcomes,
    siblings: std::ops::Range<usize>,
    index: usize,
) -> Option<usize> {
    let WorkflowEvent::ActivityScheduled {
        activity_id: loser, ..
    } = source_events.get(index)?
    else {
        return None;
    };
    let cancelled = terminals.first_terminal(*loser)?;
    // The ranked list is in resolve order, so the siblings that resolve
    // before the cancel are a prefix. The walk stops after two of them.
    let mut winners = outcomes
        .of_decision(source_events, terminals, siblings)
        .iter()
        .take_while(|(resolved, _)| *resolved < cancelled)
        .filter(|(_, sibling)| *sibling != index)
        .map(|(_, sibling)| *sibling);
    let winner = winners.next()?;
    winners.next().is_none().then_some(winner)
}

/// The siblings of each source decision that one batch has ranked by their
/// resolve position.
///
/// Every held loser of a race sits in the same decision. The resolve position
/// of a sibling does not depend on the loser that asks. Without the memo, each
/// of K losers walks the K siblings again, so a batch costs K × K lookups.
/// With it, each decision costs one walk and one sort.
#[derive(Default)]
struct RaceOutcomes {
    /// The `(resolve position, sibling index)` pairs of the siblings that
    /// resolve, in ascending order. The key is the start of the source run.
    by_start: HashMap<usize, Vec<(usize, usize)>>,
}

impl RaceOutcomes {
    /// The ranked siblings of the decision run `siblings`.
    ///
    /// [`decision_siblings`] returns a maximal run of commands, so its start
    /// fixes its end. The start is therefore a complete key.
    fn of_decision(
        &mut self,
        source_events: &[WorkflowEvent],
        terminals: &SourceTerminals,
        siblings: std::ops::Range<usize>,
    ) -> &[(usize, usize)] {
        self.by_start.entry(siblings.start).or_insert_with(|| {
            let mut ranked = siblings
                .filter_map(|sibling| {
                    resolved_at(source_events, terminals, sibling).map(|at| (at, sibling))
                })
                .collect::<Vec<_>>();
            ranked.sort_unstable();
            ranked
        })
    }
}

/// The source position where the command at `sibling` resolves, if it does.
///
/// An activity resolves at its first terminal that is not a race loser. A
/// timer resolves at its first fire after it starts. A cancelled timer lost,
/// so only a fired timer can win.
fn resolved_at(
    source_events: &[WorkflowEvent],
    terminals: &SourceTerminals,
    sibling: usize,
) -> Option<usize> {
    match &source_events[sibling] {
        WorkflowEvent::ActivityScheduled { activity_id, .. } => {
            terminals.first_outcome(*activity_id)
        }
        WorkflowEvent::TimerStarted { timer_id, .. } => source_events[sibling + 1..]
            .iter()
            .position(|event| {
                matches!(event, WorkflowEvent::TimerFired { timer_id: fired } if fired == timer_id)
            })
            .map(|after| sibling + 1 + after),
        _ => None,
    }
}

/// The scheduled positions of the fork and the source, found in one pass each.
///
/// [`held_for_its_winner`] finds the fork position, the occurrence and the
/// source position of each held loser. A scan of both histories per loser made
/// a batch of K losers cost O(K × N). This index answers each with one lookup.
/// It gives the same answers as [`scheduled_occurrence`] and [`nth_scheduled`].
struct ScheduledPositions<'a> {
    /// The index, name and 1-based occurrence of the first `ActivityScheduled`
    /// of each fork activity.
    fork_by_id: HashMap<ActivityExecId, (usize, &'a str, u32)>,
    /// The index of each source `ActivityScheduled`, by name and occurrence.
    source_by_occurrence: HashMap<(&'a str, u32), usize>,
}

impl<'a> ScheduledPositions<'a> {
    fn of(fork_events: &'a [WorkflowEvent], source_events: &'a [WorkflowEvent]) -> Self {
        let mut fork_by_id = HashMap::new();
        for (index, name, occurrence, activity_id) in Self::occurrences(fork_events) {
            fork_by_id
                .entry(activity_id)
                .or_insert((index, name, occurrence));
        }
        let source_by_occurrence = Self::occurrences(source_events)
            .map(|(index, name, occurrence, _)| ((name, occurrence), index))
            .collect();
        Self {
            fork_by_id,
            source_by_occurrence,
        }
    }

    /// Each `ActivityScheduled` of `events` with its index, name, 1-based
    /// occurrence and activity id.
    fn occurrences(
        events: &'a [WorkflowEvent],
    ) -> impl Iterator<Item = (usize, &'a str, u32, ActivityExecId)> {
        let mut seen = HashMap::<&str, u32>::new();
        events.iter().enumerate().filter_map(move |(index, event)| {
            let WorkflowEvent::ActivityScheduled {
                activity_id, name, ..
            } = event
            else {
                return None;
            };
            let count = seen.entry(name.as_str()).or_insert(0);
            *count = count.saturating_add(1);
            Some((index, name.as_str(), *count, *activity_id))
        })
    }

    /// The index, name and occurrence of the first fork `ActivityScheduled`
    /// of `id`.
    fn in_fork(&self, id: ActivityExecId) -> Option<(usize, &'a str, u32)> {
        self.fork_by_id.get(&id).copied()
    }

    /// The index of the source `ActivityScheduled` of `name` and `occurrence`.
    fn in_source(&self, name: &str, occurrence: u32) -> Option<usize> {
        self.source_by_occurrence.get(&(name, occurrence)).copied()
    }
}

/// The terminal positions of each source activity, found in one pass.
///
/// [`source_race_winner`] asks for the cancel position of each held loser.
/// [`RaceOutcomes`] asks for the outcome position of each sibling. A scan of
/// the source per question made a batch of K losers cost O(K³). This index
/// answers each question with one lookup.
struct SourceTerminals {
    /// The index of the first terminal of each activity, and the index of its
    /// first terminal that is not a race loser.
    by_activity: HashMap<ActivityExecId, (usize, Option<usize>)>,
}

impl SourceTerminals {
    fn of(source_events: &[WorkflowEvent]) -> Self {
        let mut by_activity = HashMap::<ActivityExecId, (usize, Option<usize>)>::new();
        for (index, event) in source_events.iter().enumerate() {
            let Some(id) = terminal_activity_id(event) else {
                continue;
            };
            let (_, outcome) = by_activity.entry(id).or_insert((index, None));
            if outcome.is_none() && !is_race_loser(event) {
                *outcome = Some(index);
            }
        }
        Self { by_activity }
    }

    /// The index of the first terminal of `id`, of any kind.
    fn first_terminal(&self, id: ActivityExecId) -> Option<usize> {
        self.by_activity.get(&id).map(|(first, _)| *first)
    }

    /// The index of the first terminal of `id` that is not a race loser.
    fn first_outcome(&self, id: ActivityExecId) -> Option<usize> {
        self.by_activity.get(&id).and_then(|(_, outcome)| *outcome)
    }
}

/// The task error of a race loser that a recorded fork holds.
///
/// The race cancels the loser again when its winner resolves. The task is
/// already `CANCELLED`, so `queue::cancel_activity_task` matches this mark
/// too. The race then records the loser terminal, and no scheduled activity
/// stays open in the fork history.
///
/// The terminal-task janitor keeps a marked row while its execution is live.
/// The winner can fire after the retention window.
pub const FORK_HOLD_ERROR: &str = "held by the fork record (issue #2000)";

/// The error text of the terminal that `ctx.race()` writes for a loser.
const RACE_LOSER_ERROR: &str = "lost race to a sibling branch";

/// Whether `event` is the terminal that `apply_race_loser_cancellations` writes.
///
/// The text alone is not enough. An activity can fail with the same text.
/// The engine terminal also has attempt 1, type `Error`, no retry and no
/// details, so the whole shape must match.
///
/// A cancelled cancellation scope writes the same terminal with its own text
/// (issue #1984). The scope cancels its members again through the same
/// command, so the fork holds them as it holds a race loser.
fn is_race_loser(event: &WorkflowEvent) -> bool {
    matches!(
        event,
        WorkflowEvent::ActivityFailed {
            error,
            attempt: 1,
            error_type,
            non_retryable: true,
            details: None,
            ..
        } if (error == RACE_LOSER_ERROR
            || error == crate::context::LoserCancelReason::ScopeCancelled.message())
            && error_type == "Error"
    )
}

/// Whether `event` is the abandoned-dispatch failure that the engine wrote,
/// not one that the activity returned.
///
/// An activity can fail with the same text. So the whole shape must match, as
/// in `replay.rs` (issue #1265). The engine writes attempt 1, type `Error`,
/// no retry and no details. It never dispatches the activity, so the source
/// holds no `ActivityStarted` or heartbeat for it.
fn is_synthetic(source_events: &[WorkflowEvent], event: &WorkflowEvent) -> bool {
    let WorkflowEvent::ActivityFailed {
        activity_id,
        error,
        attempt: 1,
        error_type,
        non_retryable: true,
        details: None,
    } = event
    else {
        return false;
    };
    error == crate::event::ABANDONED_DISPATCH_REASON
        && error_type == "Error"
        && !source_events.iter().any(|seen| {
            matches!(
                seen,
                WorkflowEvent::ActivityStarted { activity_id: id, .. }
                    | WorkflowEvent::ActivityHeartbeat { activity_id: id, .. }
                    if id == activity_id
            )
        })
}

/// Name, 1-based occurrence and input of the first `ActivityScheduled` whose
/// id passes `matches`.
fn scheduled_occurrence(
    events: &[WorkflowEvent],
    matches: impl Fn(ActivityExecId) -> bool,
) -> Option<(&str, u32, &Value)> {
    let (index, name, input) = events.iter().enumerate().find_map(|(index, event)| {
        let WorkflowEvent::ActivityScheduled {
            activity_id,
            name,
            input,
            ..
        } = event
        else {
            return None;
        };
        matches(*activity_id).then_some((index, name.as_str(), input))
    })?;
    let earlier = events[..index]
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityScheduled { name: other, .. } if other == name))
        .count();
    Some((name, u32::try_from(earlier + 1).unwrap_or(u32::MAX), input))
}

/// The indices of the overrides that belong to the last marker in `events`.
///
/// Only an override after the last marker counts. An override that a fork of
/// a fork carries in its prefix belongs to the earlier fork. A reset of a
/// fork copies these overrides after its own marker.
#[must_use]
pub fn own_override_indices(events: &[WorkflowEvent]) -> Vec<usize> {
    let Some(marker) = events
        .iter()
        .rposition(|event| matches!(event, WorkflowEvent::WorkflowForked { .. }))
    else {
        return Vec::new();
    };
    (marker..events.len())
        .filter(|&index| {
            matches!(
                events[index],
                WorkflowEvent::ForkActivityResultOverridden { .. }
            )
        })
        .collect()
}

/// The override for occurrence `occurrence` of `name`.
fn override_for<'a>(events: &'a [WorkflowEvent], name: &str, occurrence: u32) -> Option<&'a Value> {
    own_override_indices(events)
        .into_iter()
        .find_map(|index| match &events[index] {
            WorkflowEvent::ForkActivityResultOverridden {
                activity_name,
                occurrence: at,
                output,
            } if activity_name == name && *at == occurrence => Some(output),
            _ => None,
        })
}

const fn terminal_activity_id(event: &WorkflowEvent) -> Option<ActivityExecId> {
    match event {
        WorkflowEvent::ActivityCompleted { activity_id, .. }
        | WorkflowEvent::ActivityFailed { activity_id, .. }
        | WorkflowEvent::ActivityTimedOut { activity_id, .. } => Some(*activity_id),
        _ => None,
    }
}

/// The terminal event that the source recorded for occurrence `occurrence`
/// of `name`, when the source scheduled it with the same input.
///
/// An erased payload is no record. A tombstone never reaches the fork.
fn recorded_terminal<'a>(
    source_events: &'a [WorkflowEvent],
    name: &str,
    occurrence: u32,
    input: &Value,
) -> Option<&'a WorkflowEvent> {
    let mut seen = 0_u32;
    let (index, source_id) = source_events
        .iter()
        .enumerate()
        .find_map(|(index, event)| {
            let WorkflowEvent::ActivityScheduled {
                activity_id,
                name: scheduled,
                ..
            } = event
            else {
                return None;
            };
            if scheduled != name {
                return None;
            }
            seen += 1;
            (seen == occurrence).then_some((index, *activity_id))
        })?;
    let WorkflowEvent::ActivityScheduled {
        input: recorded_input,
        ..
    } = &source_events[index]
    else {
        return None;
    };
    if recorded_input != input || crate::erase::is_erasure_tombstone(recorded_input) {
        return None;
    }
    let terminal = source_events[index + 1..]
        .iter()
        .find(|event| terminal_activity_id(event) == Some(source_id))?;
    let erased = match terminal {
        WorkflowEvent::ActivityCompleted { output, .. } => {
            crate::erase::is_erasure_tombstone(output)
        }
        WorkflowEvent::ActivityFailed { details, .. } => details
            .as_ref()
            .is_some_and(crate::erase::is_erasure_tombstone),
        _ => false,
    };
    (!erased).then_some(terminal)
}

fn rebind(event: &WorkflowEvent, activity_id: ActivityExecId) -> WorkflowEvent {
    let mut event = event.clone();
    match &mut event {
        WorkflowEvent::ActivityCompleted {
            activity_id: id, ..
        }
        | WorkflowEvent::ActivityFailed {
            activity_id: id, ..
        }
        | WorkflowEvent::ActivityTimedOut {
            activity_id: id, ..
        } => *id = activity_id,
        _ => {}
    }
    event
}

fn unavailable(activity_id: ActivityExecId, name: &str, occurrence: u32) -> WorkflowEvent {
    WorkflowEvent::ActivityFailed {
        activity_id,
        error: format!(
            "fork has no recorded result for activity '{name}' (occurrence {occurrence}); \
             set an activity override, or fork with effects = live to run it"
        ),
        attempt: 1,
        error_type: ERROR_TYPE_FORK_EFFECT_UNAVAILABLE.to_string(),
        non_retryable: true,
        details: None,
    }
}

/// The failure of a recorded stored result whose blob no run references.
fn blob_unavailable(activity_id: ActivityExecId, key: &str) -> WorkflowEvent {
    WorkflowEvent::ActivityFailed {
        activity_id,
        error: format!(
            "fork record names payload blob {key}, which no run references any more; set an \
             activity override, or fork with effects = live to run it"
        ),
        attempt: 1,
        error_type: ERROR_TYPE_FORK_EFFECT_UNAVAILABLE.to_string(),
        non_retryable: true,
        details: None,
    }
}

/// Whether the record source exists and is not erased.
///
/// It reads the row `FOR SHARE`, as a fork does. So an erasure of the source
/// cannot commit between this check and the copy of a recorded result.
async fn record_source_is_readable(
    conn: &mut AsyncPgConnection,
    source_id: ExecutionId,
) -> HarvestResult<bool> {
    let input: Option<Value> = harvest_workflow_executions::table
        .find(source_id.as_uuid())
        .for_share()
        .select(harvest_workflow_executions::input)
        .first(conn)
        .await
        .optional()
        .map_err(database_error)?;
    Ok(input.is_some_and(|input| !crate::erase::execution_input_is_erased(&input)))
}

/// Resolve the activities that a fork just scheduled, in the same transaction.
///
/// For each activity in `scheduled` that [`resolve_activity`] serves or
/// holds, this cancels its task row, so no worker runs it. A served activity
/// also gets its outcome appended. The caller must wake the workflow when this
/// returns `true`, as for a broken session. A run that is not a fork returns at
/// once with no query.
///
/// Both histories load inflated, so an offloaded input matches its source.
/// A source that retention deleted or erased has no record. Recorded mode
/// then fails closed. A failed load of the source returns an error, so the
/// decision rolls back and retries. A transient store fault never becomes a
/// permanent `ForkEffectUnavailable`.
///
/// The caller runs this before the broken-session check and skips each
/// settled activity there. A recorded fork often carries a session that the
/// source closed. The record serves its members, not a `SessionBroken`.
///
/// # Errors
///
/// Returns [`HarvestError`] when a read or a write fails.
pub(crate) async fn serve_recorded_activities(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    is_fork: bool,
    scheduled: &[ActivityExecId],
    next_event_id: &mut i32,
    registry: &HandlerRegistry,
) -> HarvestResult<ForkSettlement> {
    let mut settlement = ForkSettlement::default();
    if !is_fork || scheduled.is_empty() {
        return Ok(settlement);
    }
    let codecs = registry.payload_codecs();
    let offloader = registry.payload_offloader();
    let fork_events = crate::store::load_history_inflated(conn, exec_id, codecs, offloader)
        .await?
        .events;
    // A live fork takes no record, so it never reads the source. A fault in
    // the source history then cannot stop its dispatch.
    let record_source = fork_marker(&fork_events).map(|(source_id, _)| source_id);
    let source_events = match fork_marker(&fork_events) {
        Some((source_id, ForkEffects::Recorded))
            if record_source_is_readable(conn, source_id).await? =>
        {
            crate::store::load_history_inflated(conn, source_id, codecs, offloader)
                .await?
                .events
        }
        _ => Vec::new(),
    };

    let batch = scheduled
        .iter()
        .map(|id| (*id, resolve_activity(&fork_events, &source_events, *id)))
        .collect();
    for (activity_id, resolution) in settle_holds(&fork_events, &source_events, batch) {
        let outcome = match resolution {
            ForkResolution::Run => continue,
            ForkResolution::Hold => None,
            ForkResolution::Serve(event) => Some(event),
        };
        let cancelled = diesel::update(
            harvest_task_queue::table
                .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
                .filter(harvest_task_queue::activity_id.eq(Some(activity_id.as_uuid())))
                .filter(crate::row_guard::row_guard(
                    harvest_task_queue::state.eq_any(["PENDING", "RUNNING"]),
                )),
        )
        .set((
            harvest_task_queue::state.eq("CANCELLED"),
            harvest_task_queue::worker_id.eq(None::<String>),
            // A held loser keeps a mark, so the race still finds it.
            harvest_task_queue::error.eq(Some(if outcome.is_some() {
                "resolved by the fork record (issue #2000)"
            } else {
                FORK_HOLD_ERROR
            })),
            harvest_task_queue::completed_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(database_error)?;
        if cancelled > 0 {
            settlement.settled.insert(activity_id);
        }
        // No open row means that a real outcome exists or is on its way.
        let Some(outcome) = outcome.filter(|_| cancelled > 0) else {
            continue;
        };
        // A served stored result names a source blob. The offloader records
        // only the blobs that it uploads, so the fork takes its own reference.
        // A blob that no run references can already be gone, so the record
        // cannot serve it.
        let mut refs = Vec::new();
        let mut outcome = outcome;
        if let (Some(key), Some(source_id)) = (stored_result_key(&outcome), record_source) {
            let named = std::collections::HashSet::from([key.clone()]);
            refs = refs_for_keys(conn, source_id, &named).await?;
            if refs.is_empty() {
                outcome = blob_unavailable(activity_id, &key);
            }
        }
        crate::store::append_events_offloaded_with_codecs(
            conn,
            exec_id,
            &[outcome],
            *next_event_id,
            offloader,
            codecs,
        )
        .await?;
        crate::store::insert_payload_refs(conn, exec_id, &refs).await?;
        *next_event_id = next_event_id.saturating_add(1);
        settlement.served = true;
    }
    Ok(settlement)
}

/// The activities that the fork record settles in one decision.
#[derive(Debug, Default)]
pub(crate) struct ForkSettlement {
    /// The activities whose task row the record cancelled.
    pub(crate) settled: std::collections::HashSet<ActivityExecId>,
    /// True when an outcome was appended. The workflow then needs a wake.
    pub(crate) served: bool,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::types::{ExternalSignalId, ExternalTarget};

    fn started(input: Value) -> WorkflowEvent {
        WorkflowEvent::WorkflowStarted {
            input,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }
    }

    fn scheduled(id: ActivityExecId, name: &str, input: Value) -> WorkflowEvent {
        WorkflowEvent::ActivityScheduled {
            activity_id: id,
            name: name.to_string(),
            input,
            queue: "default".to_string(),
        }
    }

    fn completed(id: ActivityExecId, output: Value) -> WorkflowEvent {
        WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output,
        }
    }

    fn marker(effects: ForkEffects) -> WorkflowEvent {
        WorkflowEvent::WorkflowForked {
            forked_from_exec_id: ExecutionId::new(),
            fork_event_id: 0,
            effects,
            reason: "test".to_string(),
            operator_id: "test".to_string(),
        }
    }

    /// A source that charged twice and completed.
    fn source() -> (Vec<WorkflowEvent>, ActivityExecId, ActivityExecId) {
        let first = ActivityExecId::new();
        let second = ActivityExecId::new();
        let events = vec![
            started(json!({})),
            scheduled(first, "charge", json!({ "n": 1 })),
            completed(first, json!("ch-1")),
            scheduled(second, "charge", json!({ "n": 2 })),
            completed(second, json!("ch-2")),
            WorkflowEvent::WorkflowCompleted {
                output: json!("done"),
            },
        ];
        (events, first, second)
    }

    fn output_of(resolution: ForkResolution) -> Value {
        match resolution {
            ForkResolution::Serve(WorkflowEvent::ActivityCompleted { output, .. }) => output,
            other => panic!("expected ActivityCompleted, got {other:?}"),
        }
    }

    fn is_unavailable(resolution: &ForkResolution) -> bool {
        matches!(
            resolution,
            ForkResolution::Serve(WorkflowEvent::ActivityFailed { error_type, non_retryable: true, .. })
                if error_type == ERROR_TYPE_FORK_EFFECT_UNAVAILABLE
        )
    }

    /// The one-pass index gives the same answer as the per-loser scans. The
    /// history repeats names, interleaves them, and schedules one id twice.
    #[test]
    fn scheduled_positions_match_the_scans() {
        let ids: Vec<ActivityExecId> = (0..6).map(|_| ActivityExecId::new()).collect();
        let fork = vec![
            started(json!({})),
            scheduled(ids[0], "charge", json!(1)),
            scheduled(ids[1], "ship", json!(2)),
            scheduled(ids[2], "charge", json!(3)),
            completed(ids[0], json!("a")),
            scheduled(ids[3], "charge", json!(4)),
            scheduled(ids[1], "ship", json!(5)),
            scheduled(ids[4], "ship", json!(6)),
        ];
        let source = vec![
            started(json!({})),
            scheduled(ids[5], "ship", json!(1)),
            scheduled(ids[5], "charge", json!(2)),
            scheduled(ids[5], "charge", json!(3)),
            scheduled(ids[5], "ship", json!(4)),
            scheduled(ids[5], "charge", json!(5)),
        ];
        let index = ScheduledPositions::of(&fork, &source);
        for id in &ids {
            let scanned = scheduled_occurrence(&fork, |own| own == *id).map(|(name, n, _)| {
                let at = fork
                    .iter()
                    .position(|event| {
                        matches!(event, WorkflowEvent::ActivityScheduled { activity_id, .. } if activity_id == id)
                    })
                    .expect("scheduled");
                (at, name, n)
            });
            assert_eq!(index.in_fork(*id), scanned);
            if let Some((_, name, occurrence)) = scanned {
                assert_eq!(
                    index.in_source(name, occurrence),
                    nth_scheduled(&source, name, occurrence)
                );
            }
        }
        for occurrence in 1..=4 {
            for name in ["charge", "ship", "refund"] {
                assert_eq!(
                    index.in_source(name, occurrence),
                    nth_scheduled(&source, name, occurrence)
                );
            }
        }
    }

    /// The run memo returns the run that the walk finds, for every command of
    /// a history with several decisions, in any order of questions.
    #[test]
    fn decision_runs_match_the_walk() {
        let timer = |id: &str| WorkflowEvent::TimerStarted {
            timer_id: crate::types::TimerId::new(id),
            duration_secs: 5,
        };
        let a = ActivityExecId::new();
        let events = vec![
            started(json!({})),
            scheduled(a, "charge", json!(1)),
            scheduled(a, "charge", json!(2)),
            timer("t1"),
            completed(a, json!("a")),
            scheduled(a, "ship", json!(3)),
            completed(a, json!("b")),
            timer("t2"),
            scheduled(a, "ship", json!(4)),
        ];
        let commands: Vec<usize> = (0..events.len())
            .filter(|&index| {
                matches!(
                    events[index],
                    WorkflowEvent::ActivityScheduled { .. } | WorkflowEvent::TimerStarted { .. }
                )
            })
            .collect();
        for order in [commands.clone(), commands.iter().rev().copied().collect()] {
            let mut runs = DecisionRuns::default();
            for &index in &order {
                assert_eq!(runs.of(&events, index), decision_siblings(&events, index));
            }
        }
    }

    /// The open states and the closed states cover every state, with no
    /// overlap (issue #2122). A new state then needs a decision here.
    #[test]
    fn open_fork_states_cover_every_open_state() {
        let open: Vec<&str> = open_fork_states_sql!()
            .split(", ")
            .map(|state| state.trim_matches('\''))
            .collect();
        let closed = crate::erase::TERMINAL_STATES_WITHOUT_MIGRATED;
        for state in &open {
            assert!(!closed.contains(state), "{state} is open and closed");
        }
        let mut both: Vec<&str> = open.iter().chain(closed).copied().collect();
        both.sort_unstable();
        let mut every: Vec<&str> = crate::lifecycle::WorkflowState::ALL
            .iter()
            .map(|state| state.as_str())
            .collect();
        every.sort_unstable();
        assert_eq!(both, every);
    }

    /// A stored lineage holds one link more than a new fork reads.
    #[test]
    fn stored_lineage_bound_is_one_past_the_read_bound() {
        let stored: usize = max_stored_fork_links_sql!().parse().expect("a number");
        assert_eq!(stored, MAX_FORK_LINEAGE + 1);
    }

    #[test]
    fn effects_default_to_recorded() {
        assert_eq!(ForkEffects::default(), ForkEffects::Recorded);
        let request: WorkflowForkRequest = serde_json::from_value(json!({})).unwrap();
        assert_eq!(request.effects, ForkEffects::Recorded);
        let live: WorkflowForkRequest =
            serde_json::from_value(json!({ "effects": "live" })).unwrap();
        assert_eq!(live.effects, ForkEffects::Live);
        assert!(
            serde_json::from_value::<WorkflowForkRequest>(json!({ "effects": "LIVE" })).is_err()
        );
    }

    #[test]
    fn a_fork_takes_the_recorded_result_by_occurrence() {
        let (source, _, _) = source();
        let fork_first = ActivityExecId::new();
        let fork_second = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(fork_first, "charge", json!({ "n": 1 })),
            completed(fork_first, json!("ch-1")),
            scheduled(fork_second, "charge", json!({ "n": 2 })),
        ];
        let served = resolve_activity(&fork, &source, fork_second);
        assert_eq!(output_of(served.clone()), json!("ch-2"));
        match served {
            ForkResolution::Serve(WorkflowEvent::ActivityCompleted { activity_id, .. }) => {
                assert_eq!(activity_id, fork_second, "the fork id, not the source id");
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_different_input_has_no_record() {
        let (source, _, _) = source();
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({ "n": 99 })),
        ];
        assert!(is_unavailable(&resolve_activity(&fork, &source, id)));
    }

    #[test]
    fn an_erased_record_is_not_served() {
        let (mut source, first, _) = source();
        source[2] = completed(first, crate::erase::erasure_tombstone());
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({ "n": 1 })),
        ];
        assert!(is_unavailable(&resolve_activity(&fork, &source, id)));
    }

    #[test]
    fn an_override_wins_over_the_record() {
        let (source, _, _) = source();
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            WorkflowEvent::ForkActivityResultOverridden {
                activity_name: "charge".to_string(),
                occurrence: 1,
                output: json!("stub"),
            },
            scheduled(id, "charge", json!({ "n": 1 })),
        ];
        assert_eq!(
            output_of(resolve_activity(&fork, &source, id)),
            json!("stub")
        );
    }

    #[test]
    fn a_recorded_failure_is_served_as_a_failure() {
        let first = ActivityExecId::new();
        let source = vec![
            started(json!({})),
            scheduled(first, "charge", json!({})),
            WorkflowEvent::ActivityFailed {
                activity_id: first,
                error: "declined".to_string(),
                attempt: 3,
                error_type: "CardDeclined".to_string(),
                non_retryable: true,
                details: None,
            },
        ];
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({})),
        ];
        match resolve_activity(&fork, &source, id) {
            ForkResolution::Serve(WorkflowEvent::ActivityFailed {
                activity_id,
                error_type,
                ..
            }) => {
                assert_eq!(activity_id, id);
                assert_eq!(error_type, "CardDeclined");
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_live_fork_serves_nothing() {
        let (source, _, _) = source();
        let id = ActivityExecId::new();
        // A quiet live fork runs each activity too (issue #2378).
        for effects in [ForkEffects::Live, ForkEffects::LiveQuiet] {
            let fork = vec![
                started(json!({})),
                marker(effects),
                scheduled(id, "charge", json!({ "n": 1 })),
            ];
            assert!(matches!(
                resolve_activity(&fork, &source, id),
                ForkResolution::Run
            ));
            let mut row = crate::reset::tests::execution_in_state("RUNNING");
            row.start_source = Some("fork".to_string());
            assert!(!history_is_recorded_fork(&row, &fork), "{effects:?}");
        }
    }

    #[test]
    fn only_a_plain_live_fork_notifies_its_completion() {
        let modes = [
            (ForkEffects::Recorded, false, false, "recorded"),
            (ForkEffects::Live, true, true, "live"),
            (ForkEffects::LiveQuiet, true, false, "live_quiet"),
        ];
        for (effects, live, notifies, wire) in modes {
            assert_eq!(effects.is_live(), live, "{effects:?}");
            assert_eq!(effects.notifies_completion(), notifies, "{effects:?}");
            assert_eq!(effects.as_str(), wire);
            assert_eq!(serde_json::to_value(effects).unwrap(), json!(wire));
            assert_eq!(
                serde_json::from_value::<ForkEffects>(json!(wire)).unwrap(),
                effects
            );
        }
    }

    #[test]
    fn an_activity_with_an_outcome_is_not_served_again() {
        let (source, _, _) = source();
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({ "n": 1 })),
            completed(id, json!("race")),
        ];
        assert!(matches!(
            resolve_activity(&fork, &source, id),
            ForkResolution::Run
        ));
    }

    #[test]
    fn a_race_loser_is_held_and_an_abandoned_dispatch_is_unavailable() {
        let failed = |id, error: &str| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: error.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        for (error, held) in [
            (RACE_LOSER_ERROR, true),
            (
                crate::context::LoserCancelReason::ScopeCancelled.message(),
                true,
            ),
            (crate::event::ABANDONED_DISPATCH_REASON, false),
        ] {
            let first = ActivityExecId::new();
            let source = vec![
                started(json!({})),
                scheduled(first, "slow", json!({})),
                failed(first, error),
            ];
            let id = ActivityExecId::new();
            let fork = vec![
                started(json!({})),
                marker(ForkEffects::Recorded),
                scheduled(id, "slow", json!({})),
            ];
            let resolution = resolve_activity(&fork, &source, id);
            if held {
                assert!(matches!(resolution, ForkResolution::Hold));
            } else {
                assert!(is_unavailable(&resolution), "{resolution:?}");
            }
        }
    }

    #[test]
    fn an_application_failure_with_the_abandon_text_is_served() {
        let failed = |id, attempt| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            attempt,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        // A later attempt, or a dispatched first attempt, is the activity's
        // own failure. The fork serves it as recorded.
        let (later, dispatched) = (ActivityExecId::new(), ActivityExecId::new());
        let cases = [
            vec![
                started(json!({})),
                scheduled(later, "slow", json!({})),
                failed(later, 2),
            ],
            vec![
                started(json!({})),
                scheduled(dispatched, "slow", json!({})),
                WorkflowEvent::ActivityStarted {
                    activity_id: dispatched,
                    worker_id: crate::types::WorkerId::new("w"),
                },
                failed(dispatched, 1),
            ],
        ];
        for source in cases {
            let id = ActivityExecId::new();
            let fork = vec![
                started(json!({})),
                marker(ForkEffects::Recorded),
                scheduled(id, "slow", json!({})),
            ];
            let resolution = resolve_activity(&fork, &source, id);
            assert!(
                matches!(&resolution, ForkResolution::Serve(WorkflowEvent::ActivityFailed { error, .. })
                    if error == crate::event::ABANDONED_DISPATCH_REASON),
                "{resolution:?}"
            );
        }
    }

    #[test]
    fn a_stored_result_blob_is_shared_with_the_fork() {
        let stored = crate::fan_out::StoredResult::new("s", "result-blob", 1, "c");
        let id = ActivityExecId::new();
        let prefix = [
            started(json!({})),
            scheduled(id, "charge", json!({})),
            WorkflowEvent::ActivityCompleted {
                activity_id: id,
                output: stored.to_recorded_value(),
            },
        ];
        let keys = shared_keys(&[], None, &prefix);
        assert!(keys.contains("result-blob"), "{keys:?}");
    }

    #[test]
    fn an_application_failure_with_the_race_text_is_not_a_race_loser() {
        let first = ActivityExecId::new();
        // The activity itself failed with this text after three attempts.
        let source = vec![
            started(json!({})),
            scheduled(first, "slow", json!({})),
            WorkflowEvent::ActivityFailed {
                activity_id: first,
                error: RACE_LOSER_ERROR.to_string(),
                attempt: 3,
                error_type: "Error".to_string(),
                non_retryable: false,
                details: None,
            },
        ];
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "slow", json!({})),
        ];
        let resolution = resolve_activity(&fork, &source, id);
        assert!(
            matches!(
                resolution,
                ForkResolution::Serve(WorkflowEvent::ActivityFailed { attempt: 3, .. })
            ),
            "the recorded failure is served: {resolution:?}"
        );
    }

    #[test]
    fn a_race_loser_is_held_beside_a_pending_timer() {
        let slow = ActivityExecId::new();
        let timer = crate::types::TimerId::new("t-1");
        // The timer won the source race.
        let source = vec![
            started(json!({})),
            scheduled(slow, "slow", json!({})),
            WorkflowEvent::TimerStarted {
                timer_id: timer.clone(),
                duration_secs: 5,
            },
            WorkflowEvent::TimerFired { timer_id: timer },
            WorkflowEvent::ActivityFailed {
                activity_id: slow,
                error: RACE_LOSER_ERROR.to_string(),
                attempt: 1,
                error_type: "Error".to_string(),
                non_retryable: true,
                details: None,
            },
        ];
        // The fork starts the same race. Its timer fires later and wakes the
        // run, so the loser waits for it.
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "slow", json!({})),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t-1"),
                duration_secs: 5,
            },
        ];
        let batch = vec![(id, resolve_activity(&fork, &source, id))];
        let settled = settle_holds(&fork, &source, batch);
        assert!(
            matches!(settled[0].1, ForkResolution::Hold),
            "{:?}",
            settled[0].1
        );

        // A fork decision with another timer does not repeat the race.
        let other = ActivityExecId::new();
        let changed = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(other, "slow", json!({})),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t-join"),
                duration_secs: 5,
            },
        ];
        let batch = vec![(other, resolve_activity(&changed, &source, other))];
        let settled = settle_holds(&changed, &source, batch);
        assert!(is_unavailable(&settled[0].1), "{:?}", settled[0].1);

        // An earlier timer with the same id fired before this decision. The
        // timer of this decision is still pending, so the loser waits.
        let again = ActivityExecId::new();
        let reused = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t-1"),
                duration_secs: 1,
            },
            WorkflowEvent::TimerFired {
                timer_id: crate::types::TimerId::new("t-1"),
            },
            scheduled(again, "slow", json!({})),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t-1"),
                duration_secs: 5,
            },
        ];
        let batch = vec![(again, resolve_activity(&reused, &source, again))];
        let settled = settle_holds(&reused, &source, batch);
        assert!(
            matches!(settled[0].1, ForkResolution::Hold),
            "{:?}",
            settled[0].1
        );
    }

    #[test]
    fn a_race_loser_is_held_only_beside_its_served_winner() {
        let (fast, slow) = (ActivityExecId::new(), ActivityExecId::new());
        let source = vec![
            started(json!({})),
            scheduled(fast, "fast", json!({})),
            scheduled(slow, "slow", json!({})),
            WorkflowEvent::ActivityCompleted {
                activity_id: fast,
                output: json!("won"),
            },
            WorkflowEvent::ActivityFailed {
                activity_id: slow,
                error: RACE_LOSER_ERROR.to_string(),
                attempt: 1,
                error_type: "Error".to_string(),
                non_retryable: true,
                details: None,
            },
        ];
        let settle = |ids: &[ActivityExecId], fork: &[WorkflowEvent]| {
            let batch = ids
                .iter()
                .map(|id| (*id, resolve_activity(fork, &source, *id)))
                .collect::<Vec<_>>();
            settle_holds(fork, &source, batch)
        };

        // The same race: the winner is served, so the loser is held.
        let (x, y) = (ActivityExecId::new(), ActivityExecId::new());
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(x, "fast", json!({})),
            scheduled(y, "slow", json!({})),
        ];
        let settled = settle(&[x, y], &fork);
        assert!(matches!(settled[0].1, ForkResolution::Serve(_)));
        assert!(matches!(settled[1].1, ForkResolution::Hold));

        // The fork no longer runs the winner. Nothing would wake the
        // workflow, so the loser fails closed.
        let z = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(z, "slow", json!({})),
        ];
        let settled = settle(&[z], &fork);
        assert!(is_unavailable(&settled[0].1), "{:?}", settled[0].1);
    }

    #[test]
    fn each_decision_of_a_batch_keeps_its_own_verdict() {
        let lost = |id| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: RACE_LOSER_ERROR.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        let won = |id| WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: json!("won"),
        };
        let [a1, b1, a2, b2, c2] = std::array::from_fn(|_| ActivityExecId::new());
        let source = vec![
            started(json!({})),
            scheduled(a1, "fast", json!({})),
            scheduled(b1, "slow", json!({})),
            won(a1),
            lost(b1),
            scheduled(a2, "fast", json!({})),
            scheduled(b2, "slow", json!({})),
            scheduled(c2, "extra", json!({"n": 1})),
            won(a2),
            lost(b2),
            won(c2),
        ];
        // The second fork decision changes the input of a command that is
        // not in the race. So the second race is not repeated.
        let [x1, y1, x2, y2, z2] = std::array::from_fn(|_| ActivityExecId::new());
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(x1, "fast", json!({})),
            scheduled(y1, "slow", json!({})),
            // Any event that is not a command ends the first decision.
            WorkflowEvent::TimerFired {
                timer_id: crate::types::TimerId::new("t-gap"),
            },
            scheduled(x2, "fast", json!({})),
            scheduled(y2, "slow", json!({})),
            scheduled(z2, "extra", json!({"n": 2})),
        ];
        let batch = [x1, y1, x2, y2]
            .iter()
            .map(|id| (*id, resolve_activity(&fork, &source, *id)))
            .collect::<Vec<_>>();
        let settled = settle_holds(&fork, &source, batch);
        assert!(matches!(settled[0].1, ForkResolution::Serve(_)));
        assert!(
            matches!(settled[1].1, ForkResolution::Hold),
            "{:?}",
            settled[1].1
        );
        assert!(matches!(settled[2].1, ForkResolution::Serve(_)));
        assert!(is_unavailable(&settled[3].1), "{:?}", settled[3].1);
    }

    #[test]
    fn a_decision_verdict_is_keyed_by_both_starts() {
        let source = [scheduled(ActivityExecId::new(), "a", json!({}))];
        let same = [scheduled(ActivityExecId::new(), "a", json!({}))];
        let other = [scheduled(ActivityExecId::new(), "a", json!({"n": 1}))];
        let mut decisions = DecisionVerdicts::default();
        assert!(decisions.same_commands(&source, 1, &same, 2));
        assert!(!decisions.same_commands(&source, 1, &other, 5));
        assert!(decisions.same_commands(&source, 1, &same, 2));
        assert_eq!(decisions.by_start.len(), 2);
    }

    /// The scan that [`SourceTerminals`] replaced. It reads the source once per
    /// sibling question, and it is the reference for the index.
    fn race_winner_by_scan(source_events: &[WorkflowEvent], index: usize) -> Option<usize> {
        let WorkflowEvent::ActivityScheduled {
            activity_id: loser, ..
        } = source_events.get(index)?
        else {
            return None;
        };
        let cancelled = source_events
            .iter()
            .position(|event| terminal_activity_id(event) == Some(*loser))?;
        let resolved_before = |sibling: usize| {
            match &source_events[sibling] {
            WorkflowEvent::ActivityScheduled { activity_id, .. } => {
                source_events[..cancelled].iter().any(|event| {
                    terminal_activity_id(event) == Some(*activity_id) && !is_race_loser(event)
                })
            }
            WorkflowEvent::TimerStarted { timer_id, .. } => source_events[sibling + 1..cancelled]
                .iter()
                .any(|event| matches!(event, WorkflowEvent::TimerFired { timer_id: fired } if fired == timer_id)),
            _ => false,
        }
        };
        let mut winners = decision_siblings(source_events, index)
            .filter(|sibling| *sibling != index && resolved_before(*sibling));
        let winner = winners.next()?;
        winners.next().is_none().then_some(winner)
    }

    /// Every order of every terminal mix of a three-branch race and a timer.
    fn race_histories() -> Vec<Vec<WorkflowEvent>> {
        let ids = [
            ActivityExecId::new(),
            ActivityExecId::new(),
            ActivityExecId::new(),
        ];
        let timer = crate::types::TimerId::new("t-race");
        let lost = |id| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: RACE_LOSER_ERROR.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        let won = |id| WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: json!("won"),
        };
        // Each activity has no terminal, a completion, a loser terminal, or a
        // loser terminal and then a completion.
        let activity_terminals = |id, kind: usize| match kind {
            0 => vec![],
            1 => vec![won(id)],
            2 => vec![lost(id)],
            _ => vec![lost(id), won(id)],
        };
        let timer_terminals = [
            vec![],
            vec![WorkflowEvent::TimerFired {
                timer_id: timer.clone(),
            }],
            vec![WorkflowEvent::TimerCancelled {
                timer_id: timer.clone(),
            }],
        ];
        let mut histories = Vec::new();
        for kinds in 0..64_usize {
            for timer_kind in &timer_terminals {
                let mut tail = timer_kind.clone();
                for (slot, id) in ids.iter().enumerate() {
                    tail.extend(activity_terminals(*id, (kinds >> (slot * 2)) & 3));
                }
                for order in permutations(tail.len()) {
                    let mut events = vec![
                        started(json!({})),
                        scheduled(ids[0], "a", json!({})),
                        scheduled(ids[1], "b", json!({})),
                        scheduled(ids[2], "c", json!({})),
                        WorkflowEvent::TimerStarted {
                            timer_id: timer.clone(),
                            duration_secs: 5,
                        },
                    ];
                    events.extend(order.iter().map(|at| tail[*at].clone()));
                    histories.push(events);
                }
            }
        }
        histories
    }

    /// Every order of `0..n`, by Heap's algorithm.
    fn permutations(n: usize) -> Vec<Vec<usize>> {
        fn heap(k: usize, items: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
            if k <= 1 {
                out.push(items.clone());
                return;
            }
            for i in 0..k {
                heap(k - 1, items, out);
                let swap = if k.is_multiple_of(2) { i } else { 0 };
                items.swap(swap, k - 1);
            }
        }
        let mut out = Vec::new();
        heap(n, &mut (0..n).collect(), &mut out);
        out
    }

    #[test]
    fn the_terminal_index_finds_the_winner_that_the_scan_finds() {
        let histories = race_histories();
        let mut provable = 0_usize;
        for source in &histories {
            let terminals = SourceTerminals::of(source);
            // One memo serves every loser of the history, as in a batch.
            let mut outcomes = RaceOutcomes::default();
            for index in 0..source.len() {
                let expected = race_winner_by_scan(source, index);
                let siblings = decision_siblings(source, index);
                assert_eq!(
                    source_race_winner(source, &terminals, &mut outcomes, siblings, index),
                    expected,
                    "loser at {index} of {source:#?}"
                );
                provable += usize::from(expected.is_some());
            }
        }
        // The histories reach both answers, so the check is not vacuous.
        assert!(provable > 0, "no history has a provable winner");
        assert_eq!(histories.len(), 25_443);
    }

    #[test]
    fn each_decision_of_a_history_ranks_its_own_race() {
        // Two races in two decisions. `a1` wins the first, and `b2` the second.
        let [a1, a2, b1, b2] = [(); 4].map(|()| ActivityExecId::new());
        let lost = |id| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: RACE_LOSER_ERROR.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        let won = |id| WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: json!("won"),
        };
        let source = vec![
            started(json!({})),
            scheduled(a1, "a", json!({})),
            scheduled(a2, "a", json!({})),
            won(a1),
            lost(a2),
            scheduled(b1, "b", json!({})),
            scheduled(b2, "b", json!({})),
            won(b2),
            lost(b1),
        ];
        let terminals = SourceTerminals::of(&source);
        let mut outcomes = RaceOutcomes::default();
        let mut winner_of = |index| {
            let siblings = decision_siblings(&source, index);
            source_race_winner(&source, &terminals, &mut outcomes, siblings, index)
        };
        assert_eq!(winner_of(2), Some(1));
        assert_eq!(winner_of(5), Some(6));
        // Asking again reads the memo, and the answers stay the same.
        assert_eq!(winner_of(2), Some(1));
        assert_eq!(winner_of(5), Some(6));
        for index in [2, 5] {
            assert_eq!(
                race_winner_by_scan(&source, index),
                winner_of(index),
                "loser at {index}"
            );
        }
        assert_eq!(outcomes.by_start.len(), 2);
    }

    #[test]
    fn a_loser_is_held_only_by_the_winner_of_its_own_race() {
        // The source runs `join!(race(slow, fast), other)`. `fast` wins.
        let (slow, fast, other) = (
            ActivityExecId::new(),
            ActivityExecId::new(),
            ActivityExecId::new(),
        );
        let loser = WorkflowEvent::ActivityFailed {
            activity_id: slow,
            error: RACE_LOSER_ERROR.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        let done = |id, output: &str| WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: json!(output),
        };
        let batch_of = |late: bool| {
            let mut events = vec![
                started(json!({})),
                scheduled(slow, "slow", json!({})),
                scheduled(fast, "fast", json!({})),
                scheduled(other, "other", json!({})),
            ];
            if late {
                events.extend([done(fast, "won"), loser.clone(), done(other, "o")]);
            } else {
                events.extend([done(other, "o"), done(fast, "won"), loser.clone()]);
            }
            events
        };
        let settle = |source: &[WorkflowEvent], names: &[&str]| {
            let ids = names
                .iter()
                .map(|_| ActivityExecId::new())
                .collect::<Vec<_>>();
            let mut fork = vec![started(json!({})), marker(ForkEffects::Recorded)];
            fork.extend(
                ids.iter()
                    .zip(names)
                    .map(|(id, name)| scheduled(*id, name, json!({}))),
            );
            let batch = ids
                .iter()
                .map(|id| (*id, resolve_activity(&fork, source, *id)))
                .collect::<Vec<_>>();
            settle_holds(&fork, source, batch)
        };

        // The fork serves `other`, not `fast`. Nothing cancels `slow` again,
        // so it fails closed.
        let late = batch_of(true);
        let settled = settle(&late, &["slow", "other"]);
        assert!(is_unavailable(&settled[0].1), "{:?}", settled[0].1);
        // The fork serves the winner, so the loser is held.
        let settled = settle(&late, &["slow", "fast", "other"]);
        assert!(
            matches!(settled[0].1, ForkResolution::Hold),
            "{:?}",
            settled[0].1
        );
        // Two siblings resolved before the cancel, so the winner is not
        // provable. The loser fails closed.
        let early = batch_of(false);
        let settled = settle(&early, &["slow", "fast", "other"]);
        assert!(is_unavailable(&settled[0].1), "{:?}", settled[0].1);
    }

    #[test]
    fn the_last_marker_and_its_own_overrides_count() {
        let (source, _, _) = source();
        let id = ActivityExecId::new();
        // A recorded fork of a live fork carries the live marker and an old
        // override in its prefix.
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Live),
            WorkflowEvent::ForkActivityResultOverridden {
                activity_name: "charge".to_string(),
                occurrence: 1,
                output: json!("old"),
            },
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({ "n": 1 })),
        ];
        assert_eq!(
            output_of(resolve_activity(&fork, &source, id)),
            json!("ch-1")
        );
        let mut live_last = fork;
        live_last.swap(1, 3);
        assert!(matches!(
            resolve_activity(&live_last, &source, id),
            ForkResolution::Run
        ));
    }

    #[test]
    fn a_fork_with_no_marker_fails_closed() {
        // With no marker there is no source, so the serving path passes none.
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            scheduled(id, "charge", json!({ "n": 1 })),
        ];
        assert!(is_unavailable(&resolve_activity(&fork, &[], id)));
        let mut row = crate::reset::tests::execution_in_state("RUNNING");
        row.start_source = Some("fork".to_string());
        assert!(history_is_recorded_fork(&row, &fork));
        row.start_source = Some("reset".to_string());
        assert!(!history_is_recorded_fork(&row, &fork));
    }

    fn blob(key: &str) -> crate::payload_store::OffloadedRef {
        crate::payload_store::OffloadedRef {
            blob_key: key.to_string(),
            store_id: "s".to_string(),
            byte_len: 1,
        }
    }

    #[test]
    fn only_named_payload_refs_are_copied() {
        let envelope = |key: &str| {
            json!({
                "_harvest_offload_envelope": 1,
                "store_id": "s",
                "key": key,
                "len": 1,
                "checksum": "c",
            })
        };
        let rows = [
            json!({ "data": { "output": envelope("blob-10") } }),
            json!({ "data": { "input": envelope("a\"b\\c") } }),
        ];
        let refs = vec![
            blob("blob-1"),
            blob("blob-10"),
            blob("a\"b\\c"),
            blob("blob-gone"),
        ];
        let kept = refs_named_in(refs, &envelope_keys(&rows));
        // A key that JSON escapes still matches. A key that a named key
        // contains does not.
        assert_eq!(
            kept.into_iter().map(|r| r.blob_key).collect::<Vec<_>>(),
            vec!["blob-10", "a\"b\\c"]
        );
    }

    #[test]
    fn an_input_override_keeps_the_other_stored_bytes() {
        let carryover = json!({ "_harvest_offloaded": { "key": "blob-last" } });
        let stored = json!({
            "type": "WorkflowStarted",
            "data": { "input": { "old": 1 }, "last_completion_result": carryover },
        });
        let row = with_start_input(&stored, &json!({ "new": 2 }));
        assert_eq!(row["data"]["input"], json!({ "new": 2 }));
        assert_eq!(row["data"]["last_completion_result"], carryover);
        assert_eq!(row["type"], json!("WorkflowStarted"));
    }

    #[test]
    fn own_overrides_follow_the_last_marker() {
        let over = |output: &str| WorkflowEvent::ForkActivityResultOverridden {
            activity_name: "charge".to_string(),
            occurrence: 1,
            output: json!(output),
        };
        let events = vec![
            started(json!({})),
            marker(ForkEffects::Live),
            over("old"),
            marker(ForkEffects::Recorded),
            over("new"),
        ];
        assert_eq!(own_override_indices(&events), vec![4]);
        assert_eq!(
            own_override_indices(&[started(json!({}))]),
            Vec::<usize>::new()
        );
    }

    #[test]
    fn an_unknown_request_field_is_refused() {
        assert!(
            serde_json::from_value::<WorkflowForkRequest>(json!({ "effect": "live" })).is_err()
        );
        assert!(
            serde_json::from_value::<ForkActivityOverride>(json!({
                "activity_name": "a", "occurrence": 1, "output": 1, "extra": 1
            }))
            .is_err()
        );
    }

    #[test]
    fn a_fork_point_after_the_terminal_event_is_refused() {
        let (source, _, _) = source();
        let error = validate_fork(&source, 5, &WorkflowForkRequest::default()).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::InvalidPoint(_)),
            "{error}"
        );
        assert!(validate_fork(&source, 4, &WorkflowForkRequest::default()).is_ok());
        assert!(validate_fork(&source, 0, &WorkflowForkRequest::default()).is_ok());
    }

    #[test]
    fn a_carried_mutex_grant_is_refused() {
        let events = vec![
            started(json!({})),
            WorkflowEvent::MutexGranted {
                key: "acct-1".to_string(),
                lock_seq: 1,
                acquired_at: jiff::Timestamp::now(),
            },
        ];
        let error = validate_fork(&events, 1, &WorkflowForkRequest::default()).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::CarriedMutex { ref key, event_id: 1 } if key == "acct-1"),
            "{error}"
        );
        // Before the grant, a recorded fork would fail at the acquire. So it
        // is refused at once, and only a live fork may run it.
        let error = validate_fork(&events, 0, &WorkflowForkRequest::default()).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::UnservableEffect { ref kind, event_id: 1 } if kind == "MutexGranted"),
            "{error}"
        );
        let live = WorkflowForkRequest {
            effects: ForkEffects::Live,
            ..WorkflowForkRequest::default()
        };
        assert!(validate_fork(&events, 0, &live).is_ok());
    }

    #[test]
    fn recorded_mode_refuses_an_effect_it_cannot_serve() {
        let id = ActivityExecId::new();
        let events = vec![
            started(json!({})),
            WorkflowEvent::LocalActivityScheduled {
                activity_id: id,
                name: "lookup".to_string(),
                input: json!({}),
                resolved: true,
                retry_policy: None,
                start_to_close_nanos: None,
            },
            WorkflowEvent::LocalActivityCompleted {
                activity_id: id,
                output: json!({}),
            },
        ];
        let error = validate_fork(&events, 0, &WorkflowForkRequest::default()).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::UnservableEffect { ref kind, event_id: 1 } if kind == "LocalActivityScheduled"),
            "{error}"
        );
        let live = WorkflowForkRequest {
            effects: ForkEffects::Live,
            ..WorkflowForkRequest::default()
        };
        assert!(validate_fork(&events, 0, &live).is_ok());
        assert!(validate_fork(&events, 2, &WorkflowForkRequest::default()).is_ok());
    }

    #[test]
    fn an_input_override_needs_fork_point_zero() {
        let (source, _, _) = source();
        let request = WorkflowForkRequest {
            input: Some(json!({ "n": 5 })),
            ..WorkflowForkRequest::default()
        };
        assert!(validate_fork(&source, 0, &request).is_ok());
        let error = validate_fork(&source, 2, &request).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::InvalidOverride { .. }),
            "{error}"
        );
    }

    #[test]
    fn an_override_output_passes_the_result_cap() {
        let mut registry = HandlerRegistry::new(vec![], vec![]);
        registry.max_activity_result_bytes = 16;
        let with = |output: Value| {
            vec![ForkActivityOverride {
                activity_name: "charge".to_string(),
                occurrence: 1,
                output,
            }]
        };
        assert!(check_override_outputs(&registry, &with(json!("small"))).is_ok());
        assert!(matches!(
            check_override_outputs(&registry, &with(json!("X".repeat(64)))),
            Err(WorkflowForkError::InvalidOverride { .. })
        ));
        // An output over the offload threshold is stored as a small envelope,
        // so the cap does not apply, as for a real result.
        let offloader = crate::payload_store::PayloadOffloader::new(
            std::sync::Arc::new(NoStore),
            8,
            std::sync::Arc::new(crate::telemetry::NoOpMetrics),
        );
        let mut offloading =
            HandlerRegistry::new(vec![], vec![]).with_payload_offloader(Some(offloader.into()));
        offloading.max_activity_result_bytes = 16;
        assert!(check_override_outputs(&offloading, &with(json!("X".repeat(64)))).is_ok());
    }

    /// A payload store that the cap check never calls.
    struct NoStore;

    impl crate::payload_store::PayloadStore for NoStore {
        fn store_id(&self) -> &'static str {
            "none"
        }
        fn put(&self, _bytes: &[u8]) -> crate::payload_store::PayloadStoreFuture<'_, String> {
            Box::pin(async { Ok(String::new()) })
        }
        fn get(&self, _key: &str) -> crate::payload_store::PayloadStoreFuture<'_, Vec<u8>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn delete(&self, _key: &str) -> crate::payload_store::PayloadStoreFuture<'_, ()> {
            Box::pin(async { Ok(()) })
        }
    }

    #[test]
    fn the_override_count_is_bounded() {
        let (source, _, _) = source();
        let many = |count: u32| WorkflowForkRequest {
            activity_overrides: (2..2 + count)
                .map(|occurrence| ForkActivityOverride {
                    activity_name: "charge".to_string(),
                    occurrence,
                    output: json!("stub"),
                })
                .collect(),
            ..WorkflowForkRequest::default()
        };
        let cap = u32::try_from(MAX_ACTIVITY_OVERRIDES).expect("cap");
        assert!(validate_fork(&source, 2, &many(cap)).is_ok());
        assert!(matches!(
            validate_fork(&source, 2, &many(cap + 1)),
            Err(WorkflowForkError::InvalidOverride { .. })
        ));
    }

    #[test]
    fn a_history_at_a_worker_cap_is_refused() {
        let policy = crate::context::WorkflowHistoryPolicy::default()
            .with_event_hard_cap(10)
            .with_byte_hard_cap(100);
        assert!(check_history_caps(policy, 9, 99).is_ok());
        let refused = |events, bytes| match check_history_caps(policy, events, bytes) {
            Err(WorkflowForkError::HistoryCapReached { measure, .. }) => Some(measure),
            _ => None,
        };
        assert_eq!(refused(10, 0), Some("events"));
        assert_eq!(refused(0, 100), Some("bytes"));
        let unlimited = crate::context::WorkflowHistoryPolicy::default()
            .without_event_hard_cap()
            .without_byte_hard_cap();
        assert!(check_history_caps(unlimited, u64::MAX, u64::MAX).is_ok());
    }

    #[test]
    fn an_override_must_target_an_activity_after_the_fork_point() {
        let (source, _, _) = source();
        let at = |occurrence| WorkflowForkRequest {
            activity_overrides: vec![ForkActivityOverride {
                activity_name: "charge".to_string(),
                occurrence,
                output: json!("stub"),
            }],
            ..WorkflowForkRequest::default()
        };
        assert!(validate_fork(&source, 2, &at(2)).is_ok());
        for bad in [0, 1] {
            let error = validate_fork(&source, 2, &at(bad)).unwrap_err();
            assert!(
                matches!(error, WorkflowForkError::InvalidOverride { .. }),
                "{error}"
            );
        }
        let twice = WorkflowForkRequest {
            activity_overrides: [at(2).activity_overrides, at(2).activity_overrides].concat(),
            ..WorkflowForkRequest::default()
        };
        assert!(matches!(
            validate_fork(&source, 2, &twice),
            Err(WorkflowForkError::InvalidOverride { .. })
        ));
    }

    #[test]
    fn a_derived_workflow_id_routes_to_the_source_shard() {
        let shards: Vec<ShardId> = (0..4).map(ShardId::new).collect();
        let router = crate::shard::ShardRouter::new(shards.clone(), shards, ShardId::new(0));
        for shard in 0..4 {
            for _ in 0..8 {
                let id =
                    derived_workflow_id("orders", "order-7", ShardId::new(shard), Some(&router));
                assert!(id.starts_with("order-7-fork-"), "{id}");
                assert_eq!(
                    router.pick_for_new_workflow("orders", &id),
                    ShardId::new(shard),
                    "{id}"
                );
            }
        }
        // With no router, the id is derived once, as before.
        let id = derived_workflow_id("orders", "order-7", ShardId::new(0), None);
        assert!(id.starts_with("order-7-fork-"), "{id}");
    }

    #[test]
    fn a_padded_workflow_id_is_kept_verbatim() {
        let request = WorkflowForkRequest {
            workflow_id: Some(" customer-1 ".to_string()),
            ..WorkflowForkRequest::default()
        }
        .normalized();
        assert_eq!(request.workflow_id.as_deref(), Some(" customer-1 "));
        assert!(check_workflow_id(request.workflow_id.as_deref()).is_ok());
    }

    #[test]
    fn an_explicit_empty_workflow_id_is_refused() {
        for raw in ["", "  "] {
            let request = WorkflowForkRequest {
                workflow_id: Some(raw.to_string()),
                ..WorkflowForkRequest::default()
            }
            .normalized();
            assert!(matches!(
                check_workflow_id(request.workflow_id.as_deref()),
                Err(WorkflowForkError::InvalidOverride { .. })
            ));
        }
        assert!(check_workflow_id(None).is_ok());
        assert!(check_workflow_id(Some("orders-7")).is_ok());
    }

    #[test]
    fn a_recorded_fork_refuses_to_continue_as_new() {
        let next = || WorkflowCommand::ContinueAsNew {
            input: json!({}),
            new_workflow_type: None,
        };
        assert_eq!(live_effect_refusal(&[next()]), Some("ContinueAsNew"));
        let outcome = crate::executor::WorkflowOutcome::ContinuedAsNew {
            input: json!({}),
            new_workflow_type: None,
        };
        assert_eq!(
            recorded_outcome_refusal(&outcome, &[]),
            Some("ContinueAsNew")
        );
        let suspended = crate::executor::WorkflowOutcome::Suspended {
            commands: vec![next()],
        };
        assert_eq!(
            recorded_outcome_refusal(&suspended, &[]),
            Some("ContinueAsNew")
        );
    }

    #[test]
    fn a_recorded_fork_refuses_a_live_effect_command() {
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let signal = WorkflowCommand::SignalExternalWorkflow {
            signal_id: ExternalSignalId::new(),
            target: ExternalTarget::ExecutionId(ExecutionId::new()),
            signal_name: "go".to_string(),
            payload: json!({}),
            result_tx: tx,
            already_requested: false,
            idempotency_key: None,
        };
        let marker = WorkflowCommand::RecordMarker {
            name: "m".to_string(),
            details: json!({}),
        };
        assert_eq!(live_effect_refusal(&[marker]), None);
        // A durable stream chunk goes to the stream of the fork itself.
        let chunk = WorkflowCommand::PublishDurableProgress {
            offset: 0,
            chunk: json!({ "n": 1 }),
        };
        assert_eq!(live_effect_refusal(&[chunk]), None);
        let (lock_tx, _lock_rx) = tokio::sync::oneshot::channel();
        let acquire = WorkflowCommand::AcquireMutex {
            key: "acct-1".to_string(),
            result_tx: lock_tx,
        };
        assert_eq!(live_effect_refusal(&[acquire]), Some("AcquireMutex"));
        let marker = WorkflowCommand::RecordMarker {
            name: "m".to_string(),
            details: json!({}),
        };
        assert_eq!(
            live_effect_refusal(&[marker, signal]),
            Some("SignalExternalWorkflow")
        );
    }
}
