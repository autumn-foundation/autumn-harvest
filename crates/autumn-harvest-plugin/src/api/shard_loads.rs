//! Schedule and dead-letter loads across shards.

use super::db_access::acquire_conn;
use super::errors::map_error;
use super::list_query::observe_shards;
use super::schedules::build_schedule_fanout;
use super::state::HarvestApiState;
use crate::shard_fanout::{FanoutRows, ShardObservation, collect_fanout_rows};
use autumn_harvest::dlq;
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::{DeadLetter, HarvestSchedule};
use autumn_harvest::schema::harvest_schedules;
use autumn_web::error::AutumnError;
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;

/// Fan-out the full schedule listing across every shard, merged by effective
/// name (issue #756).
///
/// Partial availability: an unreachable shard is folded into the returned
/// [`FanoutRows`] rather than failing the whole request. This is the single
/// source of truth for `GET /admin/schedules` (`list_schedules`) and
/// `GET /dags` (`list_dags`). So both degrade to `200 partial` instead of
/// `500`, and neither duplicates the query + effective-name sort.
pub(super) async fn load_schedules_from_shards(
    api_state: &HarvestApiState,
) -> Result<FanoutRows<HarvestSchedule>, AutumnError> {
    let observations = observe_shards(api_state, |_shard_id, mut conn| async move {
        harvest_schedules::table
            .order(harvest_schedules::dag_name.asc())
            .select(HarvestSchedule::as_select())
            .load(&mut conn)
            .await
            .map_err(|e| e.to_string())
    })
    .await?;
    Ok(build_schedule_fanout(observations))
}

/// Fan-out `dlq::list_dead_letters` across all shards, merged newest-first and
/// truncated to `limit`.
///
/// Partial availability (issue #756): an unreachable shard is folded into the
/// returned [`FanoutRows`] rather than failing the whole request.
pub(super) async fn load_dead_letters_from_shards(
    api_state: &HarvestApiState,
    limit: i64,
    owner: Option<&str>,
) -> Result<FanoutRows<DeadLetter>, AutumnError> {
    let owner = owner.map(ToOwned::to_owned);
    let observations = observe_shards(api_state, |_shard_id, mut conn| {
        let owner = owner.clone();
        async move {
            dlq::list_dead_letters(&mut conn, limit, owner.as_deref())
                .await
                .map_err(|e| e.to_string())
        }
    })
    .await?;

    Ok(build_dead_letter_fanout(observations, limit))
}

/// Merge, sort newest-first, and truncate per-shard dead-letter observations
/// (pure, no DB) — issue #756.
pub(super) fn build_dead_letter_fanout(
    observations: Vec<ShardObservation<DeadLetter>>,
    limit: i64,
) -> FanoutRows<DeadLetter> {
    let FanoutRows {
        mut rows,
        status,
        unavailable_shards,
    } = collect_fanout_rows(observations);
    rows.sort_by(|left, right| {
        right
            .failed_at
            .cmp(&left.failed_at)
            .then_with(|| right.id.cmp(&left.id))
    });
    rows.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    FanoutRows {
        rows,
        status,
        unavailable_shards,
    }
}

pub(super) async fn replay_dead_letter_from_shards(
    api_state: &HarvestApiState,
    dead_letter_id: uuid::Uuid,
) -> Result<uuid::Uuid, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let runtime = api_state.runtime().ok();
    let registry = runtime.as_ref().map(|r| r.registry().as_ref());

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        match dlq::replay_dead_letter(&mut conn, dead_letter_id, registry).await {
            Ok(task_id) => return Ok(task_id),
            Err(HarvestError::NotFound(_)) => {}
            Err(error) => return Err(map_error(error)),
        }
    }

    Err(AutumnError::not_found_msg(format!(
        "dead-letter {dead_letter_id}"
    )))
}
