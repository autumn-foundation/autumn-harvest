//! Workflow children, tree and lineage routes.

use super::db_access::{db_conn_for_execution, db_conn_for_execution_exact, load_execution};
use super::errors::map_error;
use super::list_filters::{
    MAX_WORKFLOW_CHILDREN_DEPTH, MAX_WORKFLOW_CHILDREN_LIMIT, WorkflowChildResponse,
    WorkflowChildrenCursor, WorkflowChildrenFilters, WorkflowChildrenResponse, WorkflowListCursor,
};
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use crate::lineage::{
    LineageLimits, LineageTreeReport, LineageWalk, PendingPage, PendingPageRows, PendingStart,
    lineage_root_node, root_row_from_execution,
};
use crate::shard_fanout::{FanoutStatus, ShardObservation, UnavailableShard};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::store;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::worker::DbPool;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use std::collections::{BTreeMap, BTreeSet, HashSet};

pub(super) async fn list_workflow_children(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<WorkflowChildrenResponse>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let exec_id = parse_execution_id(&id)?;
    let filters = parse_workflow_children_filters(&pairs)?;

    {
        let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
        load_execution(&mut conn, exec_id)
            .await
            .map_err(map_error)?;
    }

    let fanout = load_workflow_children_page_from_shards(&api_state, exec_id, &filters).await?;
    let mut rows = fanout.rows;
    sort_workflow_child_rows(&mut rows);

    let next_cursor = if rows.len() > filters.limit {
        let cursor = encode_workflow_children_cursor(&rows[filters.limit - 1]);
        rows.truncate(filters.limit);
        Some(cursor)
    } else {
        None
    };

    Ok(Json(WorkflowChildrenResponse {
        items: rows.into_iter().map(WorkflowChildResponse::from).collect(),
        next_cursor,
        status: fanout.status,
        unavailable_shards: fanout.unavailable_shards,
    }))
}

/// Query one shard for `parent_id`'s direct children, folding any failure into the observation
/// rather than propagating it.
///
/// An unreachable shard contributes zero rows and a named reason, which
/// `collect_fanout_rows` turns into a `partial` status — never a `500`.
async fn workflow_children_on_shard(
    shard_id: i32,
    shard_pool: Option<autumn_harvest::worker::DbPool>,
    parent_id: ExecutionId,
    query_filters: store::WorkflowChildFilters,
) -> crate::shard_fanout::ShardObservation<store::WorkflowChildRow> {
    let Some(shard_pool) = shard_pool else {
        return crate::shard_fanout::ShardObservation {
            shard_id,
            rows: Vec::new(),
            error: Some("no connection pool configured for this shard".to_string()),
        };
    };
    let mut conn = match autumn_harvest::replication::fenced_checkout(&shard_pool).await {
        Ok(c) => c,
        Err(e) => {
            return crate::shard_fanout::ShardObservation {
                shard_id,
                rows: Vec::new(),
                error: Some(e.to_string()),
            };
        }
    };
    match store::load_workflow_children(&mut conn, parent_id, &query_filters, 0).await {
        Ok(rows) => crate::shard_fanout::ShardObservation {
            shard_id,
            rows,
            error: None,
        },
        Err(e) => crate::shard_fanout::ShardObservation {
            shard_id,
            rows: Vec::new(),
            error: Some(e.to_string()),
        },
    }
}

/// Query one shard for the children of a whole traversal frontier.
async fn workflow_children_multi_on_shard(
    shard_id: i32,
    shard_pool: Option<autumn_harvest::worker::DbPool>,
    parent_uuids: Vec<uuid::Uuid>,
    query_filters: store::WorkflowChildFilters,
    depth: u8,
) -> crate::shard_fanout::ShardObservation<store::WorkflowChildRow> {
    let Some(shard_pool) = shard_pool else {
        return crate::shard_fanout::ShardObservation {
            shard_id,
            rows: Vec::new(),
            error: Some("no connection pool configured for this shard".to_string()),
        };
    };
    let mut conn = match autumn_harvest::replication::fenced_checkout(&shard_pool).await {
        Ok(c) => c,
        Err(e) => {
            return crate::shard_fanout::ShardObservation {
                shard_id,
                rows: Vec::new(),
                error: Some(e.to_string()),
            };
        }
    };
    match store::load_workflow_children_multi(&mut conn, &parent_uuids, &query_filters, depth).await
    {
        Ok(rows) => crate::shard_fanout::ShardObservation {
            shard_id,
            rows,
            error: None,
        },
        Err(e) => crate::shard_fanout::ShardObservation {
            shard_id,
            rows: Vec::new(),
            error: Some(e.to_string()),
        },
    }
}

/// One shard's relay rows of `parents` whose start the relay has not run
/// yet, at most `limit`. A parent writes each relay row on its own shard.
async fn pending_starts_on_shard(
    shard_id: i32,
    shard_pool: Option<autumn_harvest::worker::DbPool>,
    parents: Vec<uuid::Uuid>,
    limit: Option<i64>,
) -> ShardObservation<PendingStart> {
    let Some(shard_pool) = shard_pool else {
        return lineage_shard_unavailable(
            shard_id,
            "no connection pool configured for this shard".to_string(),
        );
    };
    let mut conn = match autumn_harvest::replication::fenced_checkout(&shard_pool).await {
        Ok(conn) => conn,
        Err(error) => return lineage_shard_unavailable(shard_id, error.to_string()),
    };
    match store::load_pending_cross_shard_starts(&mut conn, &parents, limit).await {
        Ok(rows) => ShardObservation {
            shard_id,
            rows: rows.into_iter().map(pending_start).collect(),
            error: None,
        },
        Err(error) => lineage_shard_unavailable(shard_id, error.to_string()),
    }
}

/// The shared form of a Postgres relay row that waits for its start.
pub(super) fn pending_start(row: store::PendingCrossShardStart) -> PendingStart {
    PendingStart {
        child: ExecutionId::from_uuid(row.child_exec_id),
        parent: ExecutionId::from_uuid(row.parent_exec_id),
        workflow_name: row.workflow_name,
        target_shard: row.target_shard,
        parent_close_policy: row
            .parent_close_policy
            .as_deref()
            .and_then(|policy| policy.parse().ok()),
        recorded_at: row.created_at,
    }
}

/// The relay rows of `parents` that wait for their start, from every
/// expected shard, at most `limit` from each shard.
async fn pending_starts_from_shards(
    pools: &BTreeMap<i32, DbPool>,
    expected: &BTreeSet<i32>,
    parents: &[uuid::Uuid],
    limit: Option<i64>,
) -> Vec<ShardObservation<PendingStart>> {
    futures::future::join_all(expected.iter().map(|shard_id| {
        pending_starts_on_shard(
            *shard_id,
            pools.get(shard_id).cloned(),
            parents.to_vec(),
            limit,
        )
    }))
    .await
}

/// The store form of the relay read of `page`.
fn pending_store_page(page: &PendingPage) -> store::PendingCrossShardStartPage {
    store::PendingCrossShardStartPage {
        workflow_name: page.workflow_name().map(str::to_owned),
        before: page
            .before()
            .map(|(started_at, exec_id)| store::WorkflowChildCursor {
                started_at,
                exec_id,
            }),
        limit: page.window().sql_limit(),
    }
}

/// What one shard gives of the relay rows of one children page.
struct PendingPageRead {
    /// The relay rows that the page keeps, or the error of the shard.
    observation: ShardObservation<PendingStart>,
    /// The runs that show in place of a relay row. See
    /// [`crate::lineage::split_held`].
    started: Vec<store::WorkflowChildRow>,
    /// The error of each target shard that could not give its runs.
    target_errors: Vec<(i32, String)>,
    /// Whether the read stopped at the window cap. See
    /// [`crate::lineage::MAX_PENDING_WINDOWS`].
    capped: bool,
}

/// One shard's relay rows of `parents` on one children page, window by
/// window. See [`PendingPage`].
///
/// A row whose child is in `found` drops. The read asks the target shard
/// of each row left for the run of its child, and applies the `filters` of
/// the page to it. See [`crate::lineage::split_held`]. Each such run
/// counts toward the window, as [`PendingPageRows`] says. A target that
/// cannot answer keeps its rows and makes the read partial. The read takes no
/// connection across a target read. It stops at the window cap, and then
/// sets `capped`.
async fn pending_page_on_shard(
    shard_id: i32,
    pools: &BTreeMap<i32, DbPool>,
    parents: &[uuid::Uuid],
    first: PendingPage,
    found: &HashSet<uuid::Uuid>,
    filters: &WorkflowChildrenFilters,
) -> PendingPageRead {
    let mut kept = PendingPageRows::default();
    let mut target_errors = Vec::new();
    let mut page = Some(first);
    while let Some(current) = page {
        let read = match pending_window_on_shard(pools.get(&shard_id), parents, &current).await {
            Ok(read) => read,
            Err(error) => {
                return PendingPageRead {
                    observation: lineage_shard_unavailable(shard_id, error),
                    started: kept.started,
                    target_errors,
                    capped: false,
                };
            }
        };
        let left =
            crate::lineage::unstarted(read.clone(), |child| found.contains(&child.as_uuid()));
        let mut runs = Vec::new();
        for observation in held_children_on_shards(pools, &left).await {
            match observation.error {
                Some(error) => target_errors.push((observation.shard_id, error)),
                None => runs.extend(observation.rows),
            }
        }
        let split = crate::lineage::split_held(left, runs, filters);
        page = kept.absorb(&current, &read, split);
    }
    PendingPageRead {
        observation: ShardObservation {
            shard_id,
            rows: kept.pending,
            error: None,
        },
        started: kept.started,
        target_errors,
        capped: kept.capped,
    }
}

/// One window of the relay rows of `parents` on the shard of `shard_pool`.
async fn pending_window_on_shard(
    shard_pool: Option<&DbPool>,
    parents: &[uuid::Uuid],
    page: &PendingPage,
) -> Result<Vec<PendingStart>, String> {
    let Some(shard_pool) = shard_pool else {
        return Err("no connection pool configured for this shard".to_string());
    };
    let mut conn = autumn_harvest::replication::fenced_checkout(shard_pool)
        .await
        .map_err(|error| error.to_string())?;
    store::load_pending_cross_shard_starts_page(&mut conn, parents, &pending_store_page(page))
        .await
        .map(|rows| rows.into_iter().map(pending_start).collect())
        .map_err(|error| error.to_string())
}

/// The relay rows of `parents` on one children page, from every expected
/// shard. See [`pending_page_on_shard`]. `None` is a page whose status
/// filter selects no relay row, so no shard is read.
async fn pending_page_from_shards(
    pools: &BTreeMap<i32, DbPool>,
    expected: &BTreeSet<i32>,
    parents: &[uuid::Uuid],
    page: Option<&PendingPage>,
    found: &HashSet<uuid::Uuid>,
    filters: &WorkflowChildrenFilters,
) -> Vec<PendingPageRead> {
    let Some(page) = page else {
        return Vec::new();
    };
    futures::future::join_all(expected.iter().map(|shard_id| {
        pending_page_on_shard(*shard_id, pools, parents, page.clone(), found, filters)
    }))
    .await
}

async fn load_workflow_children_page_from_shards(
    api_state: &HarvestApiState,
    parent_id: ExecutionId,
    filters: &WorkflowChildrenFilters,
) -> Result<crate::shard_fanout::FanoutRows<store::WorkflowChildRow>, AutumnError> {
    if filters.max_depth > 0 {
        return load_workflow_children_tree_from_shards(api_state, parent_id, filters).await;
    }

    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let expected = crate::shard_fanout::expected_shards(api_state, &pools);
    let query_filters = workflow_children_store_filters(filters);

    // The relay rows come first, then the child runs. So a relay that
    // creates a child and marks its row done between the reads cannot hide
    // the child. See `relay_rows_first`. The query filters, the cursor and
    // the page limit apply in SQL, to the relay rows too. So the page reads
    // the run of each relay row from its target shard, as `split_held`
    // says. The child read can list a child that the relay read gave too.
    // That child then shows once, as the child read gives it. A shard that
    // cannot give its relay rows or its runs may hide a child. Its error
    // makes the read partial too.
    let page = PendingPage::of(filters);
    let no_child = HashSet::new();
    let parents = [parent_id.as_uuid()];
    let (reads, mut observations) = crate::lineage::relay_rows_first(
        &mut (),
        async |(): &mut ()| {
            pending_page_from_shards(
                &pools,
                &expected,
                &parents,
                page.as_ref(),
                &no_child,
                filters,
            )
            .await
        },
        async |(): &mut ()| {
            futures::future::join_all(expected.iter().map(|shard_id| {
                workflow_children_on_shard(
                    *shard_id,
                    pools.get(shard_id).cloned(),
                    parent_id,
                    query_filters.clone(),
                )
            }))
            .await
        },
    )
    .await;

    let found: HashSet<uuid::Uuid> = observations
        .iter()
        .flat_map(|observation| &observation.rows)
        .map(|row| row.exec_id.as_uuid())
        .collect();
    let mut pending = Vec::new();
    let mut started = Vec::new();
    let mut capped = Vec::new();
    for read in reads {
        let mut errors: Vec<(i32, String)> = Vec::new();
        if let Some(error) = read.observation.error {
            errors.push((read.observation.shard_id, error));
        } else {
            pending.extend(read.observation.rows);
        }
        if read.capped {
            capped.push(read.observation.shard_id);
        }
        started.extend(read.started);
        errors.extend(read.target_errors);
        for (shard_id, error) in errors {
            fail_children_shard(&mut observations, shard_id, error);
        }
    }
    // A capped shard keeps its rows. One more observation names it, so
    // the page is partial.
    for shard_id in capped {
        if !observations
            .iter()
            .any(|seen| seen.shard_id == shard_id && seen.error.is_some())
        {
            observations.push(lineage_shard_unavailable(
                shard_id,
                crate::lineage::capped_reason(),
            ));
        }
    }

    let mut fanout = crate::shard_fanout::collect_fanout_rows(observations);
    let mut shown = found;
    fanout.rows.extend(
        started
            .into_iter()
            .filter(|run| shown.insert(run.exec_id.as_uuid())),
    );
    fanout.rows.extend(
        pending
            .into_iter()
            .filter(|start| !shown.contains(&start.child.as_uuid()))
            .map(|start| start.child_row(0))
            .filter(|row| {
                workflow_child_matches_filters(row, filters)
                    && workflow_child_is_after_cursor(row, filters.cursor.as_ref())
            }),
    );
    Ok(fanout)
}

/// Mark the shard `shard_id` of a children page unavailable with `error`.
///
/// A target shard of a relay row can be outside the expected shards of the
/// page. An example is a shard that this node has no pool for. Its error
/// still makes the page partial, so it gets an observation of its own.
fn fail_children_shard(
    observations: &mut Vec<ShardObservation<store::WorkflowChildRow>>,
    shard_id: i32,
    error: String,
) {
    match observations
        .iter_mut()
        .find(|failed| failed.shard_id == shard_id)
    {
        Some(failed) => {
            failed.error.get_or_insert(error);
        }
        None => observations.push(lineage_shard_unavailable(shard_id, error)),
    }
}

/// The children of `pending` that their target shard holds already.
///
/// The relay creates a child on its target shard before it marks the relay
/// row. Each target shard gets one query for all its children. Each
/// observation names the target shard, and its rows are the ids of the
/// children that the shard holds. A shard that cannot answer gives an
/// error, so the read is partial and the relay row stays.
async fn started_children_on_shards(
    pools: &BTreeMap<i32, DbPool>,
    pending: &[PendingStart],
) -> Vec<ShardObservation<uuid::Uuid>> {
    let by_target = crate::lineage::children_by_target(pending);
    futures::future::join_all(by_target.into_iter().map(|(shard_id, children)| {
        let children = children.iter().map(ExecutionId::as_uuid).collect();
        children_on_shard(shard_id, pools.get(&shard_id).cloned(), children)
    }))
    .await
}

/// The runs of the children of `pending` that their target shard holds
/// already, for a children page.
///
/// Each target shard gets one query for all its children. Each observation
/// names the target shard. A shard that cannot answer gives an error, so
/// the page is partial and the relay row stays.
async fn held_children_on_shards(
    pools: &BTreeMap<i32, DbPool>,
    pending: &[PendingStart],
) -> Vec<ShardObservation<store::WorkflowChildRow>> {
    let by_target = crate::lineage::children_by_target(pending);
    futures::future::join_all(by_target.into_iter().map(|(shard_id, children)| {
        let children = children.iter().map(ExecutionId::as_uuid).collect();
        held_runs_on_shard(shard_id, pools.get(&shard_id).cloned(), children)
    }))
    .await
}

/// The child rows of the runs of `children` that the shard `shard_id`
/// holds, as one observation.
async fn held_runs_on_shard(
    shard_id: i32,
    shard_pool: Option<DbPool>,
    children: Vec<uuid::Uuid>,
) -> ShardObservation<store::WorkflowChildRow> {
    let Some(shard_pool) = shard_pool else {
        return lineage_shard_unavailable(
            shard_id,
            "no connection pool configured for this shard".to_string(),
        );
    };
    let mut conn = match autumn_harvest::replication::fenced_checkout(&shard_pool).await {
        Ok(conn) => conn,
        Err(error) => return lineage_shard_unavailable(shard_id, error.to_string()),
    };
    match store::load_workflow_children_by_id(&mut conn, &children).await {
        Ok(rows) => ShardObservation {
            shard_id,
            rows,
            error: None,
        },
        Err(error) => lineage_shard_unavailable(shard_id, error.to_string()),
    }
}

/// The runs of `children` that the shard `shard_id` holds, as one
/// observation.
async fn children_on_shard(
    shard_id: i32,
    shard_pool: Option<DbPool>,
    children: Vec<uuid::Uuid>,
) -> ShardObservation<uuid::Uuid> {
    let Some(shard_pool) = shard_pool else {
        return lineage_shard_unavailable(
            shard_id,
            "no connection pool configured for this shard".to_string(),
        );
    };
    let mut conn = match autumn_harvest::replication::fenced_checkout(&shard_pool).await {
        Ok(conn) => conn,
        Err(error) => return lineage_shard_unavailable(shard_id, error.to_string()),
    };
    match store::load_existing_execution_ids(&mut conn, &children).await {
        Ok(rows) => ShardObservation {
            shard_id,
            rows,
            error: None,
        },
        Err(error) => lineage_shard_unavailable(shard_id, error.to_string()),
    }
}

/// Fold the relay reads of one `?depth` level into the traversal. A shard
/// error, a target error and a cap each mark the shard degraded. Returns
/// the relay rows that the level keeps and the runs that show in their
/// place.
fn absorb_tree_pending(
    reads: Vec<PendingPageRead>,
    shard_errors: &mut std::collections::BTreeMap<i32, String>,
    observed: &mut std::collections::BTreeSet<i32>,
) -> (Vec<PendingStart>, Vec<store::WorkflowChildRow>) {
    let mut pending = Vec::new();
    let mut started = Vec::new();
    for read in reads {
        for (shard_id, reason) in read.target_errors {
            shard_errors.entry(shard_id).or_insert(reason);
        }
        started.extend(read.started);
        let observation = read.observation;
        if let Some(reason) = observation.error {
            shard_errors.entry(observation.shard_id).or_insert(reason);
            continue;
        }
        if read.capped {
            shard_errors
                .entry(observation.shard_id)
                .or_insert_with(crate::lineage::capped_reason);
        }
        observed.insert(observation.shard_id);
        pending.extend(observation.rows);
    }
    (pending, started)
}

async fn load_workflow_children_tree_from_shards(
    api_state: &HarvestApiState,
    parent_id: ExecutionId,
    filters: &WorkflowChildrenFilters,
) -> Result<crate::shard_fanout::FanoutRows<store::WorkflowChildRow>, AutumnError> {
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let expected = crate::shard_fanout::expected_shards(api_state, &pools);
    let mut rows = Vec::new();
    let mut frontier = vec![parent_id];
    let mut seen = HashSet::new();
    // A shard is degraded for the WHOLE traversal once any depth level fails
    // against it. A missed level's children are missed descendants, so a
    // later `complete` would understate the gap.
    let mut shard_errors: std::collections::BTreeMap<i32, String> =
        std::collections::BTreeMap::new();
    let mut observed: std::collections::BTreeSet<i32> = std::collections::BTreeSet::new();
    // Result filters cannot constrain traversal: a nonmatching child can have
    // matching descendants, and either row may live on any shard.
    let traversal_filters = store::WorkflowChildFilters::default();
    // A relay row has no children, so the page filters apply to its read.
    let page = PendingPage::of(filters);

    for depth in 0..=filters.max_depth {
        if frontier.is_empty() {
            break;
        }

        // Batch the WHOLE frontier into one `parent_id = ANY($1)` query per shard per depth level,
        // not one query per *parent*. That costs `O(depth × shards)` round trips instead of
        // `O(nodes × shards)`. It mirrors `load_workflow_children_batch`, the batching that `GET
        // /workflows/{id}/tree` uses for this traversal shape. The parent of a given child is never
        // needed here. The next frontier is the union of all children, deduped by `seen`, and
        // result filters inspect only the row itself.
        let parent_uuids: Vec<uuid::Uuid> = frontier.iter().map(ExecutionId::as_uuid).collect();
        let mut next_frontier = Vec::new();
        // A child whose start the relay has not run yet is only a relay row
        // on the shard of its parent. It has no children yet. The page reads
        // one window of these rows from each shard, as in page mode. The
        // relay rows come first, so a relay between the reads hides no
        // child. See `relay_rows_first`.
        let (reads, observations) = crate::lineage::relay_rows_first(
            &mut (),
            async |(): &mut ()| {
                pending_page_from_shards(
                    &pools,
                    &expected,
                    &parent_uuids,
                    page.as_ref(),
                    &seen,
                    filters,
                )
                .await
            },
            async |(): &mut ()| {
                futures::future::join_all(expected.iter().map(|shard_id| {
                    workflow_children_multi_on_shard(
                        *shard_id,
                        pools.get(shard_id).cloned(),
                        parent_uuids.clone(),
                        traversal_filters.clone(),
                        depth,
                    )
                }))
                .await
            },
        )
        .await;

        for observation in observations {
            if let Some(reason) = observation.error {
                shard_errors.insert(observation.shard_id, reason);
                continue;
            }
            observed.insert(observation.shard_id);
            for row in observation.rows {
                if !seen.insert(row.exec_id.as_uuid()) {
                    continue;
                }

                next_frontier.push(row.exec_id);
                if workflow_child_matches_filters(&row, filters)
                    && workflow_child_is_after_cursor(&row, filters.cursor.as_ref())
                {
                    rows.push(row);
                }
            }
        }

        let (pending, started) = absorb_tree_pending(reads, &mut shard_errors, &mut observed);
        // A run that shows in place of a relay row is a child of this
        // level. The child read can list it too, and then it shows once.
        // Its own children belong to the next level.
        for mut run in started {
            if seen.insert(run.exec_id.as_uuid()) {
                next_frontier.push(run.exec_id);
                run.depth = depth;
                rows.push(run);
            }
        }
        for start in crate::lineage::unstarted(pending, |child| seen.contains(&child.as_uuid())) {
            seen.insert(start.child.as_uuid());
            let row = start.child_row(depth);
            if workflow_child_matches_filters(&row, filters)
                && workflow_child_is_after_cursor(&row, filters.cursor.as_ref())
            {
                rows.push(row);
            }
        }

        frontier = next_frontier;
    }

    let mut unavailable_shards: Vec<crate::shard_fanout::UnavailableShard> = shard_errors
        .into_iter()
        .map(|(shard_id, reason)| crate::shard_fanout::UnavailableShard { shard_id, reason })
        .collect();
    unavailable_shards.sort_by_key(|s| s.shard_id);
    // A shard that answered at one depth and failed at another counts as
    // degraded, so subtract the failures from the observed set before deciding
    // completeness.
    let inspected = observed
        .iter()
        .filter(|shard| !unavailable_shards.iter().any(|u| u.shard_id == **shard))
        .count();
    let status =
        crate::shard_fanout::FanoutStatus::from_counts(inspected, unavailable_shards.len());

    Ok(crate::shard_fanout::FanoutRows {
        rows,
        status,
        unavailable_shards,
    })
}

/// `GET /workflows/{id}/tree` — the full recursive descendant tree rooted at
/// `id`, across all readable shards.
///
/// [`crate::lineage::LineageWalk`] (pure, unit-tested) is the bounded,
/// cycle-safe walk. This handler owns the HTTP contract: root resolution
/// (`404`/`400`), bound validation (`400`), and the tree-vs-summary response
/// selection.
///
/// **Not admin-gated**, matching its closest siblings `GET
/// /workflows/{id}/children` (which already performs a cross-shard depth
/// traversal over the same rows) and `GET /workflows/{id}/run-chain`. This
/// route exposes the same class of data: execution rows' identity, state and
/// topology, with no payloads. Gating it while `/children` stays open would
/// be an inconsistency, not a hardening.
pub(super) async fn get_workflow_tree(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<axum::response::Response, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let exec_id = parse_execution_id(&id)?;
    let params = parse_lineage_query(&pairs)?;

    // Root lookup is O(1) shard-routed off the id's embedded shard — only the
    // *descendant* walk needs a fan-out. Deliberately the **exact** variant.
    // The lenient `db_conn_for_execution` falls back to the default shard when
    // the owning shard has no pool on this node. That turns "I cannot see
    // that shard" into a confident `404`. That would contradict this very
    // response, whose `unavailable_shards` reports exactly such a shard as
    // unreachable for the descendant walk.
    let root_execution = {
        let Some(mut conn) = db_conn_for_execution_exact(&api_state, exec_id).await? else {
            return Err(AutumnError::not_found_msg(format!(
                "workflow execution {exec_id} not found \
                 (classic DAG runs are not on the execution path)"
            )));
        };
        match load_execution(&mut conn, exec_id).await {
            Ok(execution) => execution,
            Err(HarvestError::NotFound(_)) => {
                return Err(AutumnError::not_found_msg(format!(
                    "workflow execution {exec_id} not found \
                     (classic DAG runs are not on the execution path)"
                )));
            }
            Err(err) => return Err(map_error(err)),
        }
    };

    let report = build_lineage_report(
        &api_state,
        &root_row_from_execution(&root_execution),
        params.limits,
    )
    .await;

    Ok(if params.summary {
        Json(report.into_summary()).into_response()
    } else {
        Json(report).into_response()
    })
}

/// Parsed `GET /workflows/{id}/tree` query string.
pub struct LineageQueryParams {
    pub(crate) limits: LineageLimits,
    pub(crate) summary: bool,
}

/// Parse and validate `?max_depth=`, `?max_nodes=`, `?summary=`.
///
/// An out-of-range or non-numeric bound is a `400` naming the offending
/// parameter, not a silent clamp. The response echoes the `limits` it
/// applied, so clamping would make that echo lie.
pub fn parse_lineage_query(pairs: &[(String, String)]) -> Result<LineageQueryParams, AutumnError> {
    let mut max_depth = None;
    let mut max_nodes = None;
    let mut summary = false;

    for (key, value) in pairs {
        match key.as_str() {
            "max_depth" => {
                max_depth = Some(value.trim().parse::<u32>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid max_depth '{value}'"))
                })?);
            }
            "max_nodes" => {
                max_nodes = Some(value.trim().parse::<u32>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid max_nodes '{value}'"))
                })?);
            }
            "summary" => {
                // Rejected rather than defaulted to `false`. A caller who typos
                // the value and silently receives a full tree with a 200 cannot
                // notice. Every other bound on this route is a hard 400 on an
                // invalid value.
                let v = value.trim();
                summary = match v {
                    _ if v.eq_ignore_ascii_case("true") || v == "1" => true,
                    _ if v.eq_ignore_ascii_case("false") || v == "0" => false,
                    _ => {
                        return Err(AutumnError::bad_request_msg(format!(
                            "invalid summary '{value}' (expected true or false)"
                        )));
                    }
                };
            }
            _ => {}
        }
    }

    let limits =
        LineageLimits::parse(max_depth, max_nodes).map_err(AutumnError::bad_request_msg)?;
    Ok(LineageQueryParams { limits, summary })
}

/// Drive the bounded lineage walk level by level across every expected shard.
///
/// Each level runs two batched queries, not one query per parent per shard. The first reads the
/// children of the whole frontier. The second, run once, is an existence probe over the unexpanded
/// leaves. That keeps a ~200-node/8-shard tree inside a p95 budget of 500 ms.
///
/// Never fails wholesale on an unreachable shard. The reachable shards' rows still flow, the shard
/// is named in `unavailable_shards`, and `status` degrades to `partial`/`unavailable`. A
/// cross-shard triage read must not 500 during the very incident it exists to diagnose.
///
/// **Consistency:** shards are read independently, so a deep tree may be marginally time-skewed
/// across shards. That is acceptable for triage and is documented on the endpoint.
async fn build_lineage_report(
    api_state: &HarvestApiState,
    root_row: &store::LineageChildRow,
    limits: LineageLimits,
) -> LineageTreeReport {
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let expected = crate::shard_fanout::expected_shards(api_state, &pools);

    let mut walk = LineageWalk::new(root_row.exec_id, limits);
    let mut frontier = vec![root_row.exec_id.as_uuid()];
    let mut shard_errors: BTreeMap<i32, String> = BTreeMap::new();
    // Evidence, not arithmetic: a shard is only "inspected" once it has
    // actually answered. `expected - errors` would claim a complete read on a
    // path where zero shards were queried. A budget that only fits the root
    // breaks the loop before the first round.
    let mut observed: BTreeSet<i32> = BTreeSet::new();

    for depth in 1..=limits.max_depth {
        if frontier.is_empty() || walk.is_exhausted() {
            break;
        }
        // Fetch one past the remaining budget so an overflow is *observed*
        // (and its parent named) instead of silently fitting. The relay rows
        // use the same window, so a relay backlog costs one window too.
        let window = walk.fetch_window();
        // The relay rows come first, so a relay between the reads hides no
        // child. See `relay_rows_first`.
        let (pending_observations, observations) = crate::lineage::relay_rows_first(
            &mut (),
            async |(): &mut ()| {
                pending_starts_from_shards(&pools, &expected, &frontier, Some(window.sql_limit()))
                    .await
            },
            async |(): &mut ()| {
                futures::future::join_all(expected.iter().map(|shard_id| {
                    lineage_children_on_shard(
                        *shard_id,
                        pools.get(shard_id).cloned(),
                        frontier.clone(),
                        window.sql_limit(),
                    )
                }))
                .await
            },
        )
        .await;

        // A shard whose window came back full may have had rows cut by the
        // SQL LIMIT that the budget sentinel never got to observe.
        let full: BTreeSet<i32> = observations
            .iter()
            .filter(|o| window.is_full(o.rows.len()))
            .map(|o| o.shard_id)
            .collect();
        let saturated = !full.is_empty()
            || pending_observations
                .iter()
                .any(|o| window.is_full(o.rows.len()));
        let mut rows = absorb_lineage_observations(observations, &mut shard_errors, &mut observed);
        let pending =
            absorb_lineage_observations(pending_observations, &mut shard_errors, &mut observed);
        let found: HashSet<uuid::Uuid> = rows.iter().map(|row| row.exec_id.as_uuid()).collect();
        let unlisted = crate::lineage::unstarted(pending, |child| found.contains(&child.as_uuid()));
        // A full window can leave out a child that the relay created
        // already. So its target shard says whether it holds the child.
        let cut = crate::lineage::cut_by_window(&unlisted, &full);
        let held: HashSet<uuid::Uuid> = absorb_lineage_observations(
            started_children_on_shards(&pools, &cut).await,
            &mut shard_errors,
            &mut observed,
        )
        .into_iter()
        .collect();
        rows.extend(
            crate::lineage::unstarted(unlisted, |child| held.contains(&child.as_uuid()))
                .into_iter()
                .map(PendingStart::lineage_row),
        );
        frontier = walk.admit_level(depth, rows);
        if saturated {
            walk.note_saturated_fetch_window();
        }
    }

    // Existence probe: name ONLY the unexpanded leaves that provably have
    // children, so a childless leaf is never reported as a dropped subtree.
    //
    // The live `frontier` is the authoritative unexpanded set on every exit
    // path. It is empty when the tree completed naturally, and the deepest
    // admitted level on a depth exit. It is `[root]` when the budget was spent
    // before a single round ran.
    let probe_targets = frontier;
    if !probe_targets.is_empty() {
        let observations = futures::future::join_all(expected.iter().map(|shard_id| {
            lineage_probe_on_shard(
                *shard_id,
                pools.get(shard_id).cloned(),
                probe_targets.clone(),
            )
        }))
        .await;

        let parents = absorb_lineage_observations(observations, &mut shard_errors, &mut observed);
        walk.record_probe_result(&parents);
    }

    // Retained-summary probe. A terminal child can be demoted into `harvest_execution_summaries`
    // while its parent is still live. Its execution row is then collected, so the walk above cannot
    // see it. Probe EVERY admitted id, not just the unexpanded frontier. Such a child can hang off
    // any node in the tree, not only a leaf.
    let summary_targets = walk.admitted_ids();
    if !summary_targets.is_empty() {
        let observations = futures::future::join_all(expected.iter().map(|shard_id| {
            lineage_summary_probe_on_shard(
                *shard_id,
                pools.get(shard_id).cloned(),
                summary_targets.clone(),
            )
        }))
        .await;

        let parents = absorb_lineage_observations(observations, &mut shard_errors, &mut observed);
        walk.record_retained_summary_parents(&parents);
    }

    let mut report = walk.finish(lineage_root_node(root_row));
    let inspected = observed.len();
    report.status = FanoutStatus::from_counts(inspected, shard_errors.len());
    report.unavailable_shards = shard_errors
        .into_iter()
        .map(|(shard_id, reason)| UnavailableShard { shard_id, reason })
        .collect();
    report
}

/// Why a shard could not contribute to the lineage walk.
///
/// It folds every failure mode into a `ShardObservation` error: no pool for a router-known shard,
/// connection acquire, and query. So an unreachable shard degrades the report to `partial` instead
/// of failing the whole call.
const fn lineage_shard_unavailable<R>(shard_id: i32, reason: String) -> ShardObservation<R> {
    ShardObservation {
        shard_id,
        rows: Vec::new(),
        error: Some(reason),
    }
}

/// One shard's contribution to a lineage level: the children of every frontier
/// parent that lives on this shard.
async fn lineage_children_on_shard(
    shard_id: i32,
    pool: Option<DbPool>,
    frontier: Vec<uuid::Uuid>,
    limit: i64,
) -> ShardObservation<store::LineageChildRow> {
    let Some(pool) = pool else {
        return lineage_shard_unavailable(
            shard_id,
            format!("shard {shard_id} has no configured storage pool"),
        );
    };
    let Ok(mut conn) = autumn_harvest::replication::fenced_checkout(&pool).await else {
        return lineage_shard_unavailable(
            shard_id,
            format!("database connection for shard {shard_id} could not be acquired"),
        );
    };
    match store::load_workflow_children_batch(&mut conn, &frontier, limit).await {
        Ok(rows) => ShardObservation {
            shard_id,
            rows,
            error: None,
        },
        Err(error) => lineage_shard_unavailable(shard_id, error.to_string()),
    }
}

/// One shard's contribution to the existence probe: which of the unexpanded
/// leaves have at least one child here?
async fn lineage_probe_on_shard(
    shard_id: i32,
    pool: Option<DbPool>,
    parents: Vec<uuid::Uuid>,
) -> ShardObservation<uuid::Uuid> {
    let Some(pool) = pool else {
        return lineage_shard_unavailable(
            shard_id,
            format!("shard {shard_id} has no configured storage pool"),
        );
    };
    let Ok(mut conn) = autumn_harvest::replication::fenced_checkout(&pool).await else {
        return lineage_shard_unavailable(
            shard_id,
            format!("database connection for shard {shard_id} could not be acquired"),
        );
    };
    let with_children = match store::load_parents_with_children(&mut conn, &parents).await {
        Ok(rows) => rows,
        Err(error) => return lineage_shard_unavailable(shard_id, error.to_string()),
    };
    // A child whose start the relay has not run yet is a child too. The
    // probe reads its parents only, so a relay backlog costs no rows.
    match store::load_parents_with_pending_cross_shard_starts(&mut conn, &parents).await {
        Ok(pending) => {
            let mut rows = with_children;
            for parent in pending {
                if !rows.contains(&parent) {
                    rows.push(parent);
                }
            }
            ShardObservation {
                shard_id,
                rows,
                error: None,
            }
        }
        Err(error) => lineage_shard_unavailable(shard_id, error.to_string()),
    }
}

/// One shard's contribution to the **retained-summary** probe.
///
/// It names the given nodes with a child demoted into
/// `harvest_execution_summaries`, which is absent from the tree.
/// Structurally identical to [`lineage_probe_on_shard`], with the same
/// degrade-to-`partial` failure handling, but against the summaries table. So
/// a shard that predates the summaries migration degrades rather than 500s.
async fn lineage_summary_probe_on_shard(
    shard_id: i32,
    pool: Option<DbPool>,
    parents: Vec<uuid::Uuid>,
) -> ShardObservation<uuid::Uuid> {
    let Some(pool) = pool else {
        return lineage_shard_unavailable(
            shard_id,
            format!("shard {shard_id} has no configured storage pool"),
        );
    };
    let Ok(mut conn) = autumn_harvest::replication::fenced_checkout(&pool).await else {
        return lineage_shard_unavailable(
            shard_id,
            format!("database connection for shard {shard_id} could not be acquired"),
        );
    };
    match store::load_parents_with_summary_children(&mut conn, &parents).await {
        Ok(rows) => ShardObservation {
            shard_id,
            rows,
            error: None,
        },
        Err(error) => lineage_shard_unavailable(shard_id, error.to_string()),
    }
}

/// Fold one level's (or the probe's) per-shard observations into a flat row set,
/// recording the first error seen per shard and which shards actually answered.
///
/// First-error-per-shard is deliberate: a shard that is down stays down for
/// every level, so this collapses to one `unavailable_shards` entry rather than
/// one per level.
fn absorb_lineage_observations<R>(
    observations: Vec<ShardObservation<R>>,
    shard_errors: &mut BTreeMap<i32, String>,
    observed: &mut BTreeSet<i32>,
) -> Vec<R> {
    let mut rows = Vec::new();
    for observation in observations {
        if let Some(error) = observation.error {
            shard_errors.entry(observation.shard_id).or_insert(error);
        } else {
            observed.insert(observation.shard_id);
        }
        rows.extend(observation.rows);
    }
    rows
}

fn workflow_children_store_filters(
    filters: &WorkflowChildrenFilters,
) -> store::WorkflowChildFilters {
    let query_limit = filters.limit.saturating_add(1);
    store::WorkflowChildFilters {
        statuses: filters.statuses.clone(),
        workflow_name: filters.workflow_name.clone(),
        cursor: filters
            .cursor
            .as_ref()
            .map(|cursor| store::WorkflowChildCursor {
                started_at: cursor.started_at,
                exec_id: cursor.exec_id,
            }),
        limit: Some(i64::try_from(query_limit).unwrap_or(i64::MAX)),
    }
}

pub fn parse_workflow_children_filters(
    pairs: &[(String, String)],
) -> Result<WorkflowChildrenFilters, AutumnError> {
    let mut filters = WorkflowChildrenFilters::default();

    for (key, value) in pairs {
        match key.as_str() {
            "status" => {
                for raw in value.split(',') {
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let status = parse_workflow_child_status(trimmed)?;
                    if !filters.statuses.contains(&status) {
                        filters.statuses.push(status);
                    }
                }
            }
            "workflow_name" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.workflow_name = Some(trimmed.to_string());
                }
            }
            "limit" => {
                let parsed = value.parse::<usize>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid limit '{value}'"))
                })?;
                filters.limit = parsed.clamp(1, MAX_WORKFLOW_CHILDREN_LIMIT);
            }
            "cursor" => {
                filters.cursor = Some(parse_workflow_children_cursor(value)?);
            }
            "depth" => {
                let parsed = value.parse::<u8>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid depth '{value}'"))
                })?;
                if parsed > MAX_WORKFLOW_CHILDREN_DEPTH {
                    return Err(AutumnError::bad_request_msg(format!(
                        "depth {parsed} exceeds maximum {MAX_WORKFLOW_CHILDREN_DEPTH}"
                    )));
                }
                filters.max_depth = parsed;
            }
            _ => {}
        }
    }

    Ok(filters)
}

fn parse_workflow_child_status(raw: &str) -> Result<String, AutumnError> {
    let normalized = raw
        .chars()
        .filter(|ch| *ch != '_' && *ch != '-')
        .flat_map(char::to_lowercase)
        .collect::<String>();
    let status = match normalized.as_str() {
        "running" => "RUNNING",
        "paused" => "PAUSED",
        "failed" => "FAILED",
        "completed" => "COMPLETED",
        "cancelled" | "canceled" => "CANCELLED",
        "terminated" => "TERMINATED",
        "timedout" => "TIMED_OUT",
        "continuedasnew" => "CONTINUED_AS_NEW",
        // A child whose start the relay has not run yet. No run row has this
        // state, so the filter selects the relay rows only, on both backends.
        "pendingstart" => crate::lineage::PENDING_START,
        _ => {
            return Err(AutumnError::bad_request_msg(format!(
                "unknown workflow child status '{raw}'; expected one of Running, Paused, Failed, Completed, Cancelled, Terminated, TimedOut, ContinuedAsNew, PendingStart"
            )));
        }
    };
    Ok(status.to_string())
}

pub(super) fn parse_workflow_children_cursor(
    raw: &str,
) -> Result<WorkflowChildrenCursor, AutumnError> {
    let (started_at, exec_id) = raw.split_once('|').ok_or_else(|| {
        AutumnError::bad_request_msg("invalid cursor; expected '<started_at>|<exec_id>'")
    })?;
    let started_at = autumn_harvest::time::parse::rfc3339(started_at)
        .map_err(|_| AutumnError::bad_request_msg("invalid cursor timestamp"))?;
    let exec_id = exec_id
        .parse::<uuid::Uuid>()
        .map_err(|_| AutumnError::bad_request_msg("invalid cursor execution id"))?;

    Ok(WorkflowChildrenCursor {
        started_at,
        exec_id,
    })
}

pub fn workflow_child_matches_filters(
    row: &store::WorkflowChildRow,
    filters: &WorkflowChildrenFilters,
) -> bool {
    if !filters.statuses.is_empty() && !filters.statuses.contains(&row.status) {
        return false;
    }
    if let Some(name) = &filters.workflow_name
        && row.workflow_name != *name
    {
        return false;
    }
    true
}

pub fn workflow_child_is_after_cursor(
    row: &store::WorkflowChildRow,
    cursor: Option<&WorkflowChildrenCursor>,
) -> bool {
    let Some(cursor) = cursor else {
        return true;
    };

    row.started_at < cursor.started_at
        || (row.started_at == cursor.started_at && row.exec_id.as_uuid() < cursor.exec_id)
}

pub fn sort_workflow_child_rows(rows: &mut [store::WorkflowChildRow]) {
    rows.sort_by(|left, right| {
        right
            .started_at
            .cmp(&left.started_at)
            .then_with(|| right.exec_id.as_uuid().cmp(&left.exec_id.as_uuid()))
    });
}

pub fn encode_workflow_children_cursor(row: &store::WorkflowChildRow) -> String {
    format!(
        "{}|{}",
        autumn_harvest::time::rfc3339_opts(
            row.started_at,
            autumn_harvest::time::SecondsFormat::Micros,
            true
        ),
        row.exec_id
    )
}

// ── Workflow list keyset cursor ──────────────────────────────────

/// Encode a `(created_at, exec_id)` cursor pair into the opaque token format
/// `"<rfc3339_micros>|<uuid>"`.
pub fn encode_workflow_list_cursor_raw(
    created_at: &jiff::Timestamp,
    exec_id: &uuid::Uuid,
) -> String {
    format!(
        "{}|{}",
        autumn_harvest::time::rfc3339_opts(
            *created_at,
            autumn_harvest::time::SecondsFormat::Micros,
            true
        ),
        exec_id
    )
}

pub(super) fn encode_workflow_list_cursor(row: &WorkflowExecution) -> String {
    encode_workflow_list_cursor_raw(&row.created_at, &row.id)
}

pub fn parse_workflow_cursor(raw: &str) -> Result<WorkflowListCursor, AutumnError> {
    let (ts_part, id_part) = raw.split_once('|').ok_or_else(|| {
        AutumnError::bad_request_msg("invalid cursor; expected '<created_at>|<exec_id>'")
    })?;
    let created_at = autumn_harvest::time::parse::rfc3339(ts_part)
        .map_err(|_| AutumnError::bad_request_msg("invalid cursor: bad timestamp"))?;
    let exec_id = id_part
        .parse::<uuid::Uuid>()
        .map_err(|_| AutumnError::bad_request_msg("invalid cursor: bad execution id"))?;
    Ok(WorkflowListCursor {
        created_at,
        exec_id,
    })
}

pub(super) fn workflow_child_status_label(status: &str) -> String {
    match status {
        "RUNNING" => "Running",
        "PAUSED" => "Paused",
        "FAILED" => "Failed",
        "COMPLETED" => "Completed",
        "CANCELLED" => "Cancelled",
        "TERMINATED" => "Terminated",
        "TIMED_OUT" => "TimedOut",
        "CONTINUED_AS_NEW" => "ContinuedAsNew",
        crate::lineage::PENDING_START => "PendingStart",
        other => other,
    }
    .to_string()
}

impl From<store::WorkflowChildRow> for WorkflowChildResponse {
    fn from(row: store::WorkflowChildRow) -> Self {
        Self {
            exec_id: row.exec_id.to_string(),
            workflow_name: row.workflow_name,
            status: workflow_child_status_label(&row.status),
            started_at: row.started_at,
            completed_at: row.completed_at,
            error_summary: row.error_summary,
            shard_id: row.shard_id,
            depth: row.depth,
        }
    }
}
