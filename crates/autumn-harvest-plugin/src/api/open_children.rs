//! The open children of one run, from every shard.
//!
//! The stack, the diagnosis and the UI detail of a run list its children.
//! A spawned child gets its own execution id, so it can live on another
//! shard than its parent. So each of these reads asks every expected shard,
//! as the children route does. A child whose start the relay has not run
//! yet is only a relay row on the shard of its parent. These reads show it
//! with the state [`PENDING_START`](crate::lineage::PENDING_START).
//!
//! These routes have no `partial` marker. A shard that cannot answer gives
//! no rows and a warning in the log. The run itself is on a shard that
//! answered, so the read still shows what it can.

use super::state::HarvestApiState;
use crate::lineage::{PENDING_START, PendingStart};
use crate::shard_fanout::ShardObservation;
use autumn_harvest::error::database_error;
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::store;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::worker::DbPool;
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;
use std::collections::{BTreeMap, HashSet};

/// The states of a run that ended. An open child has none of them.
const TERMINAL_STATES: [&str; 6] = [
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMED_OUT",
    "CONTINUED_AS_NEW",
    "TERMINATED",
];

/// One open child of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenChild {
    /// The id of the child.
    pub exec_id: uuid::Uuid,
    /// The workflow type of the child.
    pub workflow_name: String,
    /// The state of the child, or `PENDING_START` for a relay row.
    pub state: String,
    /// Whether the child is detached. A detached child has a parent-close
    /// policy, and it never wakes its parent.
    pub detached: bool,
}

impl OpenChild {
    /// The open child of a relay row that waits for its start.
    fn pending(start: PendingStart) -> Self {
        Self {
            exec_id: start.child.as_uuid(),
            workflow_name: start.workflow_name,
            state: PENDING_START.to_owned(),
            detached: start.parent_close_policy.is_some(),
        }
    }
}

/// The open children of `parent` on every expected shard, in id order.
///
/// The read takes the relay rows first, then the child runs, as a children
/// page does. So a relay that starts a child between the reads hides no
/// child. A child that both reads give shows once, as its run.
pub async fn open_children_on_shards(
    api_state: &HarvestApiState,
    parent: ExecutionId,
) -> Vec<OpenChild> {
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let expected = crate::shard_fanout::expected_shards(api_state, &pools);
    let parents = [parent.as_uuid()];
    let (relay, runs) = crate::lineage::relay_rows_first(
        &mut (),
        async |(): &mut ()| {
            futures::future::join_all(expected.iter().map(|shard_id| {
                pending_on_shard(*shard_id, pools.get(shard_id).cloned(), &parents)
            }))
            .await
        },
        async |(): &mut ()| {
            futures::future::join_all(expected.iter().map(|shard_id| {
                open_runs_on_shard(*shard_id, pools.get(shard_id).cloned(), parent)
            }))
            .await
        },
    )
    .await;
    let mut children: Vec<OpenChild> = rows_of(runs, parent);
    let mut shown: HashSet<uuid::Uuid> = children.iter().map(|child| child.exec_id).collect();
    let unlisted: Vec<PendingStart> = rows_of(relay, parent)
        .into_iter()
        .filter(|start| !shown.contains(&start.child.as_uuid()))
        .collect();
    // The open read leaves out a child that ended. A relay row can still
    // wait when its child ended, so the target shard tells which children
    // exist, in each state. The row of an ended child drops. The relay can
    // create a child after the open read, so an open run that this probe
    // finds shows in place of its row.
    let by_target = crate::lineage::children_by_target(&unlisted);
    let existing: BTreeMap<uuid::Uuid, OpenChild> = rows_of(
        futures::future::join_all(by_target.iter().map(|(shard_id, ids)| {
            existing_runs_on_shard(*shard_id, pools.get(shard_id).cloned(), ids)
        }))
        .await,
        parent,
    )
    .into_iter()
    .map(|child| (child.exec_id, child))
    .collect();
    children.extend(probed_children(unlisted, &existing, &mut shown));
    children.sort_by_key(|child| child.exec_id);
    children
}

/// The open children of the relay rows in `unlisted`, after the probe of
/// their target shards gave `existing`. An ended run drops its row. An open
/// run shows in place of its row. A row with no run shows as
/// `PENDING_START`. Each child shows once, by `shown`.
fn probed_children(
    unlisted: Vec<PendingStart>,
    existing: &BTreeMap<uuid::Uuid, OpenChild>,
    shown: &mut HashSet<uuid::Uuid>,
) -> Vec<OpenChild> {
    let mut children = Vec::new();
    for start in unlisted {
        let id = start.child.as_uuid();
        if !shown.insert(id) {
            continue;
        }
        match existing.get(&id) {
            Some(run) if TERMINAL_STATES.contains(&run.state.as_str()) => {}
            Some(run) => children.push(run.clone()),
            None => children.push(OpenChild::pending(start)),
        }
    }
    children
}

/// The direct children of `parent` on every expected shard, oldest first,
/// at most `limit` of them. The UI detail shows them.
pub async fn direct_children_on_shards(
    api_state: &HarvestApiState,
    parent: ExecutionId,
    limit: i64,
) -> Vec<WorkflowExecution> {
    let pools: BTreeMap<i32, DbPool> = crate::shard_fanout::pools_by_shard(api_state);
    let expected = crate::shard_fanout::expected_shards(api_state, &pools);
    let observations = futures::future::join_all(expected.iter().map(|shard_id| {
        direct_runs_on_shard(*shard_id, pools.get(shard_id).cloned(), parent, limit)
    }))
    .await;
    let mut children = rows_of(observations, parent);
    children.sort_by_key(|child| (child.created_at, child.id));
    children.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    children
}

/// The rows of each shard that answered. Each failed shard logs a warning.
fn rows_of<R>(observations: Vec<ShardObservation<R>>, parent: ExecutionId) -> Vec<R> {
    let mut rows = Vec::new();
    for observation in observations {
        if let Some(error) = observation.error {
            tracing::warn!(
                shard_id = observation.shard_id,
                %parent,
                %error,
                "a shard gave no children of the run"
            );
        }
        rows.extend(observation.rows);
    }
    rows
}

/// A connection to the shard `shard_id`, or the observation of its error.
async fn checkout<R>(
    shard_id: i32,
    pool: Option<DbPool>,
) -> Result<autumn_harvest::replication::FencedConn, ShardObservation<R>> {
    let unavailable = |error: String| ShardObservation {
        shard_id,
        rows: Vec::new(),
        error: Some(error),
    };
    let Some(pool) = pool else {
        return Err(unavailable(
            "no connection pool configured for this shard".to_owned(),
        ));
    };
    autumn_harvest::replication::fenced_checkout(&pool)
        .await
        .map_err(|error| unavailable(error.to_string()))
}

/// The observation of `rows`, or of the error of the read.
fn observed<R, E: std::fmt::Display>(
    shard_id: i32,
    rows: Result<Vec<R>, E>,
) -> ShardObservation<R> {
    match rows {
        Ok(rows) => ShardObservation {
            shard_id,
            rows,
            error: None,
        },
        Err(error) => ShardObservation {
            shard_id,
            rows: Vec::new(),
            error: Some(error.to_string()),
        },
    }
}

/// The relay rows of `parents` on one shard that wait for their start.
async fn pending_on_shard(
    shard_id: i32,
    pool: Option<DbPool>,
    parents: &[uuid::Uuid],
) -> ShardObservation<PendingStart> {
    let mut conn = match checkout(shard_id, pool).await {
        Ok(conn) => conn,
        Err(observation) => return observation,
    };
    let rows = store::load_pending_cross_shard_starts(&mut conn, parents, None)
        .await
        .map(|rows| {
            rows.into_iter()
                .map(super::children::pending_start)
                .collect()
        });
    observed(shard_id, rows)
}

/// The open child runs of `parent` on one shard.
async fn open_runs_on_shard(
    shard_id: i32,
    pool: Option<DbPool>,
    parent: ExecutionId,
) -> ShardObservation<OpenChild> {
    let mut conn = match checkout(shard_id, pool).await {
        Ok(conn) => conn,
        Err(observation) => return observation,
    };
    let rows = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(parent.as_uuid())))
        .filter(harvest_workflow_executions::state.ne_all(TERMINAL_STATES))
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::state,
            harvest_workflow_executions::parent_close_policy,
        ))
        .load::<(uuid::Uuid, String, String, Option<String>)>(&mut conn)
        .await
        .map_err(database_error)
        .map(open_children_of);
    observed(shard_id, rows)
}

/// The runs of `children` that the shard `shard_id` holds, in each state.
async fn existing_runs_on_shard(
    shard_id: i32,
    pool: Option<DbPool>,
    children: &[ExecutionId],
) -> ShardObservation<OpenChild> {
    let mut conn = match checkout(shard_id, pool).await {
        Ok(conn) => conn,
        Err(observation) => return observation,
    };
    let ids: Vec<uuid::Uuid> = children.iter().map(ExecutionId::as_uuid).collect();
    let rows = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq_any(ids))
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::state,
            harvest_workflow_executions::parent_close_policy,
        ))
        .load::<(uuid::Uuid, String, String, Option<String>)>(&mut conn)
        .await
        .map_err(database_error)
        .map(open_children_of);
    observed(shard_id, rows)
}

/// The open children of the rows of a run read.
fn open_children_of(rows: Vec<(uuid::Uuid, String, String, Option<String>)>) -> Vec<OpenChild> {
    rows.into_iter()
        .map(|(exec_id, workflow_name, state, policy)| OpenChild {
            exec_id,
            workflow_name,
            state,
            detached: policy.is_some(),
        })
        .collect()
}

/// The direct child runs of `parent` on one shard, oldest first, at most
/// `limit`.
async fn direct_runs_on_shard(
    shard_id: i32,
    pool: Option<DbPool>,
    parent: ExecutionId,
    limit: i64,
) -> ShardObservation<WorkflowExecution> {
    let mut conn = match checkout(shard_id, pool).await {
        Ok(conn) => conn,
        Err(observation) => return observation,
    };
    let rows = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(parent.as_uuid())))
        .order((
            harvest_workflow_executions::created_at.asc(),
            harvest_workflow_executions::id.asc(),
        ))
        .limit(limit)
        .select(WorkflowExecution::as_select())
        .load(&mut conn)
        .await
        .map_err(database_error);
    observed(shard_id, rows)
}

#[cfg(test)]
#[path = "open_children/tests.rs"]
mod tests;
