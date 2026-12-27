//! `GET ui/workers`: the worker fleet and the paused queue banner.
//!
//! The filters, the paging, the banner and the markup are the shared
//! Postgres code. The worker rows come from the registry on the control
//! database. A slot of a lapsed slot owner shows as a shard that the page
//! cannot read, as a down Postgres shard does. The paused queue banner reads
//! the holds of each file of the fleet.

use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Query, State};
use maud::Markup;

use super::super::api::ApiState;
use super::super::{HarvestSqliteError, fanout, workers};
use crate::ui::{PausedQueueScan, ShardWorkerResult, WorkerListParams};

/// `GET ui/workers`. The page reads the fleet with no filter, so the fleet
/// counts ignore the filters of the page, as on Postgres.
pub(super) async fn list(
    State(state): State<ApiState>,
    Query(params): Query<WorkerListParams>,
) -> Result<Markup, AutumnError> {
    let registry = workers::workers_of(&state)?;
    let shard_results: Vec<ShardWorkerResult> = registry
        .observations(&state)
        .await
        .into_iter()
        .map(|observation| {
            let rows = observation.rows.into_iter().map(|(_, row)| row).collect();
            let result = observation.error.map_or(Ok(rows), Err);
            (ShardId::new(observation.shard_id), result)
        })
        .collect();
    let paused_queues = paused_queues(&state).await;
    Ok(crate::ui::workers_page(
        &params,
        &shard_results,
        &paused_queues,
    ))
}

/// The queue holds of each file, merged as the Postgres banner merges the
/// holds of each shard. A file that cannot be read is an unreadable shard.
/// Its holds are unknown, so the banner warns.
async fn paused_queues(state: &ApiState) -> PausedQueueScan {
    let observations = fanout::observe(state, |shard, handle| async move {
        let rows = handle.list_paused_queues().await?;
        Ok::<_, HarvestSqliteError>(rows.into_iter().map(|row| (shard, row)).collect())
    })
    .await;
    let mut per_shard = Vec::new();
    let mut unreadable_shards = Vec::new();
    for observation in observations {
        if observation.error.is_some() {
            unreadable_shards.push(observation.shard_id);
        } else {
            per_shard.extend(observation.rows);
        }
    }
    unreadable_shards.sort_unstable();
    PausedQueueScan {
        rows: crate::ui::merge_paused_queue_banner_rows(per_shard, &fanout::expected(state)),
        unreadable_shards,
    }
}
