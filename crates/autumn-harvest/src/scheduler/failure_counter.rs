//! The consecutive failure counter of a schedule.

use jiff_diesel::ToDiesel;

use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::{BoolExpressionMethods, ExpressionMethods};
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

/// Increment the consecutive failure counter for the schedule associated with
/// `workflow_name` when a schedule-triggered execution reaches `FAILED` or
/// `TIMED_OUT`.  If the counter now equals or exceeds the configured limit,
/// auto-pause the schedule and emit the `harvest.schedule.auto_paused` metric.
///
/// `schedule_id` overrides the `workflow_id`-prefix heuristic when the caller
/// already has the schedule UUID (e.g. retry executions whose `workflow_id` does
/// not start with `"sched:"`).
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
pub async fn maybe_increment_schedule_failure_counter(
    conn: &mut diesel_async::AsyncPgConnection,
    workflow_id: &str,
    workflow_name: &str,
    schedule_id: Option<uuid::Uuid>,
    origin: Option<&str>,
    metrics: &dyn crate::telemetry::MetricsRecorder,
) {
    use crate::schema::harvest_schedules::dsl;

    // Only scheduled-cadence failures count toward the auto-pause threshold.
    // Backfill and manual-trigger runs are deliberately excluded: a backfill
    // storm or an operator ad-hoc fire should not trip the consecutive-failure
    // circuit breaker.  NULL origin is treated as scheduled (legacy rows
    // pre-dating the origin column, or the quarantine path which lacks
    // execution context).
    if matches!(origin, Some(o) if o != crate::execution::ORIGIN_SCHEDULED) {
        return;
    }

    // Retry executions carry an explicit `schedule_id`; original scheduled
    // executions embed the UUID in the `workflow_id` prefix.  Bail out only
    // when neither source provides a schedule reference.
    if schedule_id.is_none() && !workflow_id.starts_with("sched:") {
        return;
    }

    // Extract the schedule UUID from the explicit field or from the
    // `workflow_id` prefix ("sched:{schedule_uuid}:{workflow_name}:{ts}").
    let schedule_uuid: Option<uuid::Uuid> = schedule_id.or_else(|| {
        workflow_id
            .strip_prefix("sched:")
            .and_then(|s| s.split(':').next())
            .and_then(|s| uuid::Uuid::parse_str(s).ok())
    });

    let now = Timestamp::now();

    // Resolve the schedule IDs to update.  When the workflow_id encodes a schedule
    // UUID (new format) we target that row directly.  For legacy workflow_ids we fall
    // back to a workflow_name scan so old in-flight executions are still counted.
    let ids_to_update: Vec<uuid::Uuid> = if let Some(sid) = schedule_uuid {
        vec![sid]
    } else {
        match dsl::harvest_schedules
            .filter(dsl::workflow_name.eq(workflow_name))
            .filter(dsl::consecutive_failure_limit.is_not_null())
            .filter(dsl::consecutive_failure_limit.gt(0))
            .filter(dsl::auto_paused_at.is_null())
            .select(dsl::id)
            .load(conn)
            .await
            .map_err(crate::error::database_error)
        {
            Ok(ids) => ids,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    workflow_name,
                    "harvest: failed to load schedule ids for failure counter increment"
                );
                return;
            }
        }
    };

    for id in ids_to_update {
        // Atomic SQL increment — avoids the read-modify-write race when two scheduled
        // executions for the same schedule fail concurrently.
        let incremented: Option<(i32, Option<i32>)> = diesel::update(
            dsl::harvest_schedules
                .find(id)
                .filter(dsl::consecutive_failure_limit.is_not_null())
                .filter(dsl::consecutive_failure_limit.gt(0))
                .filter(dsl::auto_paused_at.is_null()),
        )
        .set((
            dsl::consecutive_failure_count.eq(dsl::consecutive_failure_count + 1),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .returning((
            dsl::consecutive_failure_count,
            dsl::consecutive_failure_limit,
        ))
        .get_result(conn)
        .await
        .optional()
        .unwrap_or_else(|e| {
            tracing::warn!(
                error = %e,
                workflow_name,
                schedule_id = %id,
                "harvest: failed to increment schedule failure counter"
            );
            None
        });

        let Some((new_count, Some(limit))) = incremented else {
            continue;
        };

        if limit > 0 && new_count >= limit {
            // Transition to auto-paused.  The filter guards against a double-set when
            // two concurrent failures both cross the threshold at the same time.
            let pause_result = diesel::update(
                dsl::harvest_schedules
                    .find(id)
                    .filter(dsl::auto_paused_at.is_null()),
            )
            .set(dsl::auto_paused_at.eq(Some(now).to_diesel()))
            .execute(conn)
            .await;

            match pause_result {
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        workflow_name,
                        schedule_id = %id,
                        "harvest: failed to set auto_paused_at on schedule"
                    );
                }
                Ok(rows_set) if rows_set > 0 => {
                    tracing::info!(
                        workflow_name,
                        schedule_id = %id,
                        consecutive_failure_count = new_count,
                        consecutive_failure_limit = limit,
                        "harvest: schedule auto-paused after consecutive execution failures"
                    );
                    metrics.record_schedule_auto_paused(workflow_name);
                }
                Ok(_) => {}
            }
        }
    }
}

/// Reset the consecutive failure counter to zero for the schedule associated with
/// `workflow_name` when a schedule-triggered execution reaches `COMPLETED`.
/// Also clears `auto_paused_at` so the schedule resumes firing automatically.
///
/// `schedule_id` overrides the `workflow_id`-prefix heuristic when the caller
/// already has the schedule UUID (e.g. retry executions whose `workflow_id` does
/// not start with `"sched:"`).
#[cfg(feature = "db")]
pub async fn maybe_reset_schedule_failure_counter(
    conn: &mut diesel_async::AsyncPgConnection,
    workflow_id: &str,
    workflow_name: &str,
    schedule_id: Option<uuid::Uuid>,
    origin: Option<&str>,
) {
    use crate::schema::harvest_schedules::dsl;

    // Only reset on scheduled-cadence successes (mirrors the increment guard).
    if matches!(origin, Some(o) if o != crate::execution::ORIGIN_SCHEDULED) {
        return;
    }

    if schedule_id.is_none() && !workflow_id.starts_with("sched:") {
        return;
    }

    let schedule_uuid: Option<uuid::Uuid> = schedule_id.or_else(|| {
        workflow_id
            .strip_prefix("sched:")
            .and_then(|s| s.split(':').next())
            .and_then(|s| uuid::Uuid::parse_str(s).ok())
    });

    let now = Timestamp::now();
    let result = if let Some(sid) = schedule_uuid {
        diesel::update(
            dsl::harvest_schedules.find(sid).filter(
                dsl::consecutive_failure_count
                    .gt(0)
                    .or(dsl::auto_paused_at.is_not_null()),
            ),
        )
        .set((
            dsl::consecutive_failure_count.eq(0),
            dsl::auto_paused_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
    } else {
        diesel::update(
            dsl::harvest_schedules
                .filter(dsl::workflow_name.eq(workflow_name))
                .filter(dsl::consecutive_failure_limit.is_not_null())
                .filter(
                    dsl::consecutive_failure_count
                        .gt(0)
                        .or(dsl::auto_paused_at.is_not_null()),
                ),
        )
        .set((
            dsl::consecutive_failure_count.eq(0),
            dsl::auto_paused_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
    };

    if let Err(e) = result {
        tracing::warn!(
            error = %e,
            workflow_name,
            "harvest: failed to reset schedule failure counter on completion"
        );
    }
}
