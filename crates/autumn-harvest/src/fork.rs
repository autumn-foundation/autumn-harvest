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

use diesel::prelude::*;
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl, SelectableHelper};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::Value;
use uuid::Uuid;

use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::{HarvestError, HarvestResult, database_error};
pub use crate::event::ForkEffects;
use crate::event::WorkflowEvent;
pub use crate::fork_plan::{
    ERROR_TYPE_FORK_EFFECT_UNAVAILABLE, FORK_HOLD_ERROR, ForkActivityOverride, ForkResolution,
    ForkResult, MAX_ACTIVITY_OVERRIDES, WorkflowForkError, WorkflowForkRequest, fork_marker,
    live_effect_refusal, own_override_indices, recorded_outcome_refusal, resolve_activity,
    settle_holds, validate_fork,
};
use crate::fork_plan::{
    check_history_caps, check_workflow_id, derived_workflow_id, fork_tail, served_blob_unavailable,
    skip_reason_to_error, stored_result_key,
};
use crate::models::{HarvestEvent, WorkflowExecution};
use crate::payload_codec::PayloadCodecs;
use crate::reset::enqueue_fork_workflow_task;
use crate::schema::{harvest_events, harvest_task_queue, harvest_workflow_executions};
use crate::types::{ActivityExecId, ExecutionId, ShardId, StartSource};
use crate::worker::HandlerRegistry;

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
    let request = crate::fork_plan::refuse_deep_payloads(request.normalized())?;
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
    let request = crate::fork_plan::refuse_deep_payloads(request.normalized())?;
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
    let request = crate::fork_plan::refuse_deep_payloads(request.normalized())?;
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
    check_override_outputs(registry, offloader, &events, &request.activity_overrides)?;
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
    let workflow_id = if let Some(workflow_id) = request.workflow_id.clone() {
        workflow_id
    } else {
        let router = crate::shard::GLOBAL_SHARD_ROUTER
            .read()
            .ok()
            .and_then(|guard| guard.as_ref().cloned());
        derived_workflow_id(
            &source.workflow_name,
            &source.workflow_id,
            ShardId::new(source.shard_id),
            router.as_ref(),
        )?
    };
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
            Err(crate::fork_plan::unchecked_key_refusal(
                workflow_id,
                expected,
                &shards,
            ))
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
/// marker, or a marker with no `effects` key, fails safe, as recorded. A
/// live fork and a quiet live fork read no source.
const ANY_RECORDED_FORK_SQL: &str = "SELECT EXISTS ( \
        SELECT 1 FROM unnest($1::uuid[]) AS f(id) \
         WHERE COALESCE((SELECT m.event_data -> 'data' ->> 'effects' FROM harvest_events m \
                 WHERE m.workflow_exec_id = f.id AND m.event_type = 'WorkflowForked' \
                 ORDER BY m.event_id DESC LIMIT 1), 'recorded') NOT IN ('live', 'live_quiet') \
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
/// A real result passes the same cap, so an override cannot pass the payload
/// guard of the deployment.
///
/// The cap is the one that the source run recorded for the occurrence, see
/// [`recorded_result_cap`](crate::fork_plan::recorded_result_cap). A source
/// occurrence with no recorded cap reads the registry of this process. With
/// neither, the output is not checked. An output that the offloader takes out
/// of line is exempt, as a real result is.
fn check_override_outputs(
    registry: Option<&HandlerRegistry>,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    source_events: &[WorkflowEvent],
    overrides: &[ForkActivityOverride],
) -> Result<(), WorkflowForkError> {
    let offloader = offloader.or_else(|| registry.and_then(HandlerRegistry::payload_offloader));
    for item in overrides {
        let recorded = crate::fork_plan::recorded_result_cap(
            source_events,
            &item.activity_name,
            item.occurrence,
        );
        let Some(cap) = recorded
            .or_else(|| registry.map(|registry| registry.activity_result_cap(&item.activity_name)))
        else {
            continue;
        };
        let observed = serde_json::to_vec(&item.output).map_or(0, |bytes| bytes.len() as u64);
        // The offloader stores a large output as a small envelope. The worker
        // exempts a real result for the same reason.
        let offload_applies = offloader.is_some_and(|offloader| observed > offloader.threshold());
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

/// Whether `execution` is a fork of issue #2000. A cheap in-memory check.
///
/// A reset of a fork keeps `start_source = fork`, so it stays a fork.
#[must_use]
pub fn is_fork(execution: &WorkflowExecution) -> bool {
    execution.start_source.as_deref() == Some(StartSource::Fork.as_str())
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
                outcome = served_blob_unavailable(activity_id, &key);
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
    use crate::fork_plan::test_events::*;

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
        assert!(check_override_outputs(Some(&registry), None, &[], &with(json!("small"))).is_ok());
        assert!(matches!(
            check_override_outputs(Some(&registry), None, &[], &with(json!("X".repeat(64)))),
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
        assert!(
            check_override_outputs(Some(&offloading), None, &[], &with(json!("X".repeat(64))))
                .is_ok()
        );
    }

    /// The cap that the source run recorded wins over the registry of this
    /// process, also when this process does not register the activity. A
    /// source occurrence with no recorded cap reads the registry.
    #[test]
    fn an_override_output_passes_the_recorded_cap_of_the_source() {
        let scheduled = |cap: Option<u64>| WorkflowEvent::ActivityScheduled {
            activity_id: crate::types::ActivityExecId::new(),
            name: "charge".to_string(),
            input: json!(null),
            queue: "default".to_string(),
            result_cap: cap,
        };
        let source = vec![scheduled(Some(100)), scheduled(None)];
        let at = |occurrence: u32, bytes: usize| {
            vec![ForkActivityOverride {
                activity_name: "charge".to_string(),
                occurrence,
                output: json!("X".repeat(bytes)),
            }]
        };
        let mut registry = HandlerRegistry::new(vec![], vec![]);
        registry.max_activity_result_bytes = 16;
        // Over the cap of this process, under the recorded cap.
        assert!(check_override_outputs(Some(&registry), None, &source, &at(1, 60)).is_ok());
        assert!(check_override_outputs(None, None, &source, &at(1, 60)).is_ok());
        let refused = check_override_outputs(Some(&registry), None, &source, &at(1, 200));
        assert!(
            matches!(&refused, Err(WorkflowForkError::InvalidOverride { message }) if message.contains("over the cap of 100")),
            "{refused:?}"
        );
        // No recorded cap: the registry of this process applies.
        let refused = check_override_outputs(Some(&registry), None, &source, &at(2, 60));
        assert!(
            matches!(&refused, Err(WorkflowForkError::InvalidOverride { message }) if message.contains("over the cap of 16")),
            "{refused:?}"
        );
        // No recorded cap and no registry: nothing to check against.
        assert!(check_override_outputs(None, None, &source, &at(2, 60)).is_ok());
    }

    /// A registration of `name` whose result cap is `max_result_bytes`.
    fn capped_activity(
        name: &'static str,
        max_result_bytes: Option<u64>,
    ) -> crate::info::ActivityInfo {
        fn handler<'a>(
            _ctx: &'a crate::context::ActivityContext,
            input: Value,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>
        {
            Box::pin(async move { Ok(input) })
        }
        crate::info::ActivityInfo {
            name,
            module: "fork",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            is_local: false,
            max_input_bytes: None,
            max_result_bytes,
            requires: None,
            handler,
            input_schema: None,
            output_schema: None,
        }
    }

    /// The `max_result_bytes` of an activity raises the cap of its override
    /// output, as it raises the cap of a real result. An activity that this
    /// process does not register gets the default cap, also when another
    /// build declares a larger one. The SQLite twin is
    /// `fork::an_override_output_passes_the_declared_result_cap`.
    #[test]
    fn an_override_output_passes_the_declared_result_cap() {
        let mut registry = HandlerRegistry::new(
            vec![],
            vec![
                capped_activity("charge", Some(64)),
                capped_activity("refund", None),
            ],
        );
        registry.max_activity_result_bytes = 16;
        let with = |activity_name: &str, output: Value| {
            vec![ForkActivityOverride {
                activity_name: activity_name.to_string(),
                occurrence: 1,
                output,
            }]
        };
        // 42 bytes: over the default cap, under the declared cap.
        let mid = json!("X".repeat(40));
        assert!(
            check_override_outputs(Some(&registry), None, &[], &with("charge", mid.clone()))
                .is_ok()
        );
        let Err(WorkflowForkError::InvalidOverride { message }) = check_override_outputs(
            Some(&registry),
            None,
            &[],
            &with("charge", json!("X".repeat(80))),
        ) else {
            panic!("an output over the declared cap is refused");
        };
        assert!(message.contains("over the cap of 64"), "{message}");
        // No declared cap, and no registration: the default cap applies.
        for name in ["refund", "unregistered"] {
            let Err(WorkflowForkError::InvalidOverride { message }) =
                check_override_outputs(Some(&registry), None, &[], &with(name, mid.clone()))
            else {
                panic!("{name}: an output over the default cap is refused");
            };
            assert!(message.contains("over the cap of 16"), "{name}: {message}");
        }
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

    /// The labels in the `NOT IN` list of a pin query.
    fn skipped_labels(sql: &str) -> Vec<&str> {
        let list = sql
            .split("NOT IN (")
            .nth(1)
            .and_then(|rest| rest.split(')').next());
        list.unwrap_or_default()
            .split(',')
            .map(|label| label.trim().trim_matches('\''))
            .collect()
    }

    // Each live mode reads no source, so the pin skips it. The match fails to
    // compile when a new mode comes, so the list cannot drift.
    #[test]
    fn the_fork_pin_skips_each_live_mode() {
        let modes = |effects: ForkEffects| match effects {
            ForkEffects::Recorded | ForkEffects::Live | ForkEffects::LiveQuiet => effects,
        };
        let skipped = skipped_labels(ANY_RECORDED_FORK_SQL);
        for effects in [
            ForkEffects::Recorded,
            ForkEffects::Live,
            ForkEffects::LiveQuiet,
        ]
        .map(modes)
        {
            assert_eq!(
                skipped.contains(&effects.as_str()),
                effects.is_live(),
                "{effects:?}"
            );
        }
    }
}
