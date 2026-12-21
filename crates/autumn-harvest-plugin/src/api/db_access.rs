//! Connection checkout for an execution, a shard or a DAG.

use super::errors::map_error;
use super::state::HarvestApiState;
use autumn_harvest::error::{HarvestError, HarvestResult, database_error};
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::DbPool;
use autumn_web::error::AutumnError;
use diesel::{OptionalExtension, QueryDsl, SelectableHelper};
use diesel_async::{AsyncPgConnection, RunQueryDsl};

pub async fn load_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<WorkflowExecution> {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

/// A handler's connection. Under [`run_dr_fenced`], a lost guard ends its backend, so a statement
/// it sent cannot commit after a bump.
pub type PoolConn = autumn_harvest::replication::FencedConn;

fn map_pool_error(error: &impl ToString) -> AutumnError {
    AutumnError::service_unavailable_msg(error.to_string())
}

/// Check out a connection for a handler. Under [`run_dr_fenced`], the wait stays below a bump's
/// lock timeout, and a failed checkout drops the request's fence guards. See
/// [`autumn_harvest::replication::fenced_checkout`].
pub async fn acquire_conn(pool: &DbPool) -> Result<PoolConn, AutumnError> {
    autumn_harvest::replication::fenced_checkout(pool)
        .await
        .map_err(|error| map_pool_error(&error))
}

/// Resolve a connection to the shard that currently hosts `exec_id`.
///
/// Routes through `shard_rebalance::conn_for_execution_forwarded`. So an execution an operator
/// rebalanced onto another shard is still found by the `ExecutionId` a caller captured before the
/// move. The identity contract that makes shard rebalancing safe is *"any id captured before the
/// migration continues to resolve after it"*. The ~40 single-execution management routes reach it
/// through this chokepoint.
///
/// A single-shard deployment pays nothing. With one pool there is nowhere to migrate to, so the
/// forwarding probe is skipped, and this is the plain `pool_for_execution` checkout. A multi-shard
/// deployment pays one primary-key lookup against a partial index that is empty until an operator
/// rebalances.
pub async fn db_conn_for_execution(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> Result<PoolConn, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    ::autumn_harvest::shard_rebalance::conn_for_execution_forwarded(pool.sharded_pool(), exec_id)
        .await
        .map_err(|error| map_pool_error(&error))
}

/// [`db_conn_for_execution`], also returning the shard the connection was checked out from.
///
/// A caller that needs both a connection AND the shard to attribute it to
/// must use this. This is for audit logging on a path with no row already
/// loaded, say. It must not follow up with a separate
/// [`resolve_shard_best_effort`] call. A second resolution checks out its
/// own connection, which can deadlock a pool-size-one shard against the
/// one already held here.
pub async fn db_conn_for_execution_with_shard(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> Result<(PoolConn, ShardId), AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    ::autumn_harvest::shard_rebalance::conn_for_execution_forwarded_with_shard(
        pool.sharded_pool(),
        exec_id,
    )
    .await
    .map_err(|error| map_pool_error(&error))
}

/// The shard `exec_id` currently lives on — `None` on any resolution failure. This is for a caller
/// with no row or live connection in hand to read `shard_id` off of directly. It is the only way to
/// get the execution's actual residence, instead of its `ExecutionId`'s origin shard bits. Used for
/// best-effort audit attribution (mirroring [`audit_decoded_read`]'s own fail-open shape). Also
/// used, where establishing a LISTEN connection cannot wait for an existence check, for resolving
/// which database to listen against.
pub async fn resolve_shard_best_effort(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> Option<ShardId> {
    let pool = api_state.storage_pool().ok()?;
    ::autumn_harvest::shard_rebalance::resolve_execution_shard(pool.sharded_pool(), exec_id)
        .await
        .ok()
}

/// Whether `error` is the request's shard fence refusing a checkout. The match is on the variant,
/// never on the message text.
const fn left_shard_fence(error: &HarvestError) -> bool {
    matches!(error, HarvestError::OutsideShardFence { .. })
}

/// The outcome of a checkout an SSE producer makes on a run's live shard.
///
/// The producers run under the request's shard fence. A cutover after the
/// stream opened moves the run to a shard the policy never saw. The fence
/// then refuses every checkout there. The producer must not keep waiting on
/// the old shard. The keepalive pings would hold the connection open, and
/// the client would never reconnect. So a fenced miss ends the stream with
/// an `error` frame. The reconnect is authorized against the live shard.
pub(super) enum FencedCheckout<T> {
    /// The checkout succeeded.
    Ready(T),
    /// A transient failure. The producer keeps its listener and retries on
    /// the next tick, as it did before the fence existed.
    Retry,
    /// The run left the request's shard fence. The producer ends the stream.
    LeftFence,
}

impl<T> FencedCheckout<T> {
    /// Sort an engine result into the three outcomes.
    fn from_result(result: HarvestResult<T>) -> Self {
        match result {
            Ok(value) => Self::Ready(value),
            Err(error) if left_shard_fence(&error) => Self::LeftFence,
            Err(_) => Self::Retry,
        }
    }
}

/// [`db_conn_for_execution`] for an SSE producer. It keeps the engine error,
/// so a fenced miss is told apart from a transient failure by its variant.
pub(super) async fn stream_conn_for_execution(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> FencedCheckout<PoolConn> {
    let Ok(pool) = api_state.storage_pool() else {
        return FencedCheckout::Retry;
    };
    FencedCheckout::from_result(
        ::autumn_harvest::shard_rebalance::conn_for_execution_forwarded(
            pool.sharded_pool(),
            exec_id,
        )
        .await,
    )
}

/// [`stream_conn_for_execution`], also returning the shard of the connection.
///
/// A read with a shard-local cursor needs both. One checkout gives both, so
/// the read never resolves the shard a second time.
pub(super) async fn stream_conn_and_shard_for_execution(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> FencedCheckout<(PoolConn, ShardId)> {
    let Ok(pool) = api_state.storage_pool() else {
        return FencedCheckout::Retry;
    };
    FencedCheckout::from_result(
        ::autumn_harvest::shard_rebalance::conn_for_execution_forwarded_with_shard(
            pool.sharded_pool(),
            exec_id,
        )
        .await,
    )
}

/// The shard `exec_id` lives on now, for an SSE producer's listener rebind.
/// The walk follows the forwarding pointer with a checkout on each hop, so
/// a run that moved outside the fence is caught here first.
pub(super) async fn stream_live_shard(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> FencedCheckout<ShardId> {
    let Ok(pool) = api_state.storage_pool() else {
        return FencedCheckout::Retry;
    };
    FencedCheckout::from_result(
        ::autumn_harvest::shard_rebalance::resolve_execution_shard(pool.sharded_pool(), exec_id)
            .await,
    )
}

/// Resolve a connection to the shard that *owns* `exec_id`, with **no default
/// fallback** — for reads whose answer is "does this execution exist?".
///
/// [`db_conn_for_execution`] routes through `ShardedDbPool::pool_for_execution`,
/// which falls back to the **default** shard when the id's encoded shard has no
/// configured pool. For an existence question that fallback is a correctness
/// hazard. Take a shard-add rollout: step 2 of the documented procedure widens
/// `readable_shards` *before* this process has the new pool. The lookup then
/// silently queries the wrong database, finds nothing, and answers a confident
/// `404` for a run that may exist on its own shard.
///
/// This variant fails closed instead, mirroring the business-id resolver:
///
/// - `Err` → `503` when the owning shard is one this deployment claims but
///   cannot query, so existence is undetermined.
/// - `Ok(None)` when the id encodes a shard neither the pools nor the router
///   know about. Nothing here could host it, so the caller's `404` is honest.
///
/// [`shard_fanout::expected_shards`] decides membership. The lineage fan-out
/// uses the same helper. So one request never calls a shard `unavailable` for
/// descendants while implying "does not exist" for the root.
///
/// Only `GET /workflows/{id}/tree` uses this. The lenient
/// [`db_conn_for_execution`] stays for the ~40 other single-execution routes.
/// Switching them all changes behaviour across the whole management API and
/// belongs in its own slice.
pub async fn db_conn_for_execution_exact(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> Result<Option<PoolConn>, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    if let Some(shard_pool) = pool.sharded_pool().exact_pool_for_execution(exec_id) {
        // The origin shard is reachable, but the run may have been rebalanced off it. Follow the
        // durable forwarding pointer, preserving this helper's exact/no-default contract. Without
        // it, `/tree`, `/logs` and `PATCH /triage` read the sealed source instead of the live copy.
        // Triage even WRITES it, and each reports success.
        let _ = shard_pool;
        return ::autumn_harvest::shard_rebalance::conn_for_execution_forwarded(
            pool.sharded_pool(),
            exec_id,
        )
        .await
        .map(Some)
        .map_err(|error| map_pool_error(&error));
    }
    let shard = exec_id.shard().as_i32();
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    if crate::shard_fanout::expected_shards(api_state, &pools).contains(&shard) {
        return Err(AutumnError::service_unavailable_msg(format!(
            "shard {shard} owns execution {exec_id} but has no configured storage \
             pool on this node; cannot determine whether it exists without \
             risking a false 404"
        )));
    }
    Ok(None)
}

pub async fn db_conn_for_shard(
    api_state: &HarvestApiState,
    shard: ShardId,
) -> Result<PoolConn, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    acquire_conn(pool.pool_for(shard)).await
}

/// Acquire a connection for `shard` with **no** default-shard fallback.
///
/// [`db_conn_for_shard`] resolves through `pool_for`, which silently returns
/// the default shard's pool when `shard` has no pool of its own. For an
/// explicitly *pinned* start that fallback is a correctness failure, not a
/// convenience. The execution id, the response and the row's `shard_id` column
/// would all report the pinned shard. But the data would land in the default
/// shard's database. That silent residency breach surfaces only later, when the
/// pinned shard's pool is wired up and those executions become invisible. Fail
/// loudly instead.
pub(super) async fn db_conn_for_pinned_shard(
    api_state: &HarvestApiState,
    shard: ShardId,
) -> Result<PoolConn, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let shard_pool = pool.exact_pool_for(shard).ok_or_else(|| {
        AutumnError::service_unavailable_msg(format!(
            "shard {shard} has no configured connection pool; it is known to the router but not \
             yet serviceable, so a workflow cannot be pinned to it"
        ))
    })?;
    acquire_conn(shard_pool).await
}

pub(super) async fn db_conn_for_dag(
    api_state: &HarvestApiState,
    dag_name: &str,
) -> Result<PoolConn, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    db_conn_for_shard(api_state, runtime.router.pick_for_dag(dag_name)).await
}
