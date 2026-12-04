//! Find, insert and convergence checks of workflow-schedule rows.

use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

use crate::error::{HarvestError, HarvestResult};
use crate::models::{HarvestSchedule, NewHarvestSchedule};
use crate::policy::{OverlapPolicy, Schedule, WorkflowSchedule};
use crate::schema::harvest_schedules;

use super::cadence::next_run_after;
use super::cadence::schedule_expr;
use super::dag_schedule::merge_pause_metadata_into_schedule;
use super::name_holder::NameHolder;
use super::name_holder::WorkflowNameHolder;
use super::name_holder::classify_workflow_name_holder;
use super::name_holder::release_squatted_workflow_name;
use super::overlap::buffered_runs_to_json;
use super::overlap::parse_buffered_runs;
use super::registration::find_converged_workflow_schedule;
use super::runtime::RegisteredDag;
use super::update::AppliedScheduleUpdate;
use super::update::apply_workflow_schedule_update;

/// Upsert a `harvest_schedules` row for a [`WorkflowSchedule`].
///
/// Unified DAG schedules first reuse any existing classic DAG row keyed by
/// `dag_name`, then write `workflow_name` onto that row. Workflow-only schedules
/// use `ON CONFLICT (workflow_name) DO NOTHING` so concurrent scheduler instances
/// cannot produce duplicate rows. A subsequent `UPDATE` refreshes all mutable
/// fields, preserving `is_paused` (managed independently via pause/resume).
///
/// The `workflow_name` holder is looked up **without** a `dag_name` predicate
/// (issue #1157). The `dag_name IS NULL` restriction hid a third row shape, a
/// non-NULL, non-matching `dag_name`. The resulting write was a permanent
/// unique violation. See [`WorkflowNameHolder`].
async fn find_reusable_dag_workflow_schedule(
    conn: &mut AsyncPgConnection,
    dag_name: &str,
    workflow_name: &str,
) -> HarvestResult<Option<HarvestSchedule>> {
    use crate::schema::harvest_schedules::dsl;

    let dag_row = dsl::harvest_schedules
        .filter(dsl::dag_name.eq(dag_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    let name_row = dsl::harvest_schedules
        .filter(dsl::workflow_name.eq(workflow_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    // The holder being the DAG row itself is not a conflict at all.
    let foreign_holder = match (&dag_row, &name_row) {
        (Some(dag), Some(holder)) if dag.id == holder.id => None,
        _ => name_row.as_ref(),
    };

    let holder_shape = foreign_holder.map_or(NameHolder::Absent, |row| {
        row.dag_name
            .as_deref()
            .map_or(NameHolder::Unowned, NameHolder::OwnedBy)
    });

    match classify_workflow_name_holder(dag_name, workflow_name, holder_shape) {
        WorkflowNameHolder::Vacant => Ok(dag_row),
        WorkflowNameHolder::WorkflowOnly => {
            #[expect(
                clippy::expect_used,
                reason = "the classifier gives this variant only for a present holder"
            )]
            let workflow_only_row = foreign_holder.expect("classified from a present holder");
            match dag_row {
                Some(dag_row) => {
                    let dag_row =
                        merge_pause_metadata_into_schedule(conn, &dag_row, workflow_only_row)
                            .await?;
                    diesel::delete(dsl::harvest_schedules.find(workflow_only_row.id))
                        .execute(conn)
                        .await
                        .map_err(crate::error::database_error)?;
                    Ok(Some(dag_row))
                }
                None => Ok(Some(workflow_only_row.clone())),
            }
        }
        WorkflowNameHolder::Squatter => {
            #[expect(
                clippy::expect_used,
                reason = "the classifier gives this variant only for a present holder"
            )]
            let squatter = foreign_holder.expect("classified from a present holder");
            if !release_squatted_workflow_name(conn, squatter, workflow_name).await? {
                // The holder stopped matching the classified squat between the
                // read above and the write. The public registration path takes
                // no advisory lock, so a peer can legitimately re-stamp that
                // row's `workflow_name` in that window. Nulling it anyway drops a
                // valid schedule off the due list, silently and permanently.
                // Refuse instead. The next pass (tick backoff, or the caller on
                // the public path) re-resolves from scratch against the row.
                return Err(HarvestError::Config(format!(
                    "schedule registration raced a concurrent pass: the holder of \
                     workflow_name '{workflow_name}' (schedule {}) changed while \
                     dag '{dag_name}' was reclaiming it; retrying will re-resolve it",
                    squatter.id
                )));
            }
            // `dag_row` may be None; the caller then inserts, now unobstructed.
            Ok(dag_row)
        }
        WorkflowNameHolder::Conflict => {
            #[expect(
                clippy::expect_used,
                reason = "the classifier gives this variant only for a present holder"
            )]
            let holder = foreign_holder.expect("classified from a present holder");
            Err(HarvestError::Config(format!(
                "schedule registration conflict: workflow_name '{workflow_name}' requested by \
                 dag '{dag_name}' is already owned by schedule {} (dag_name {:?}); \
                 refusing to reassign it. Rename one of the two schedules.",
                holder.id, holder.dag_name
            )))
        }
    }
}

async fn insert_dag_workflow_schedule_if_missing(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    dag_name: &str,
    expr: Option<&str>,
) -> HarvestResult<HarvestSchedule> {
    use crate::schema::harvest_schedules::dsl;

    let row = NewHarvestSchedule {
        id: uuid::Uuid::new_v4(),
        dag_name: Some(dag_name),
        schedule_expr: expr,
        timezone: ws.schedule.timezone_str(),
        catchup: ws.catchup,
        max_active_runs: i32::try_from(ws.max_active_runs).unwrap_or(i32::MAX),
        is_paused: ws.paused,
        workflow_name: Some(&ws.workflow_name),
        workflow_input: Some(ws.input.clone()),
        queue_name: Some(ws.queue_name.as_str()),
        jitter_secs: i64::try_from(ws.jitter.as_secs()).unwrap_or(i64::MAX),
        overlap_policy: ws.overlap_policy.as_str(),
        buffered_runs: serde_json::json!([]),
        buffer_all_max: i32::try_from(ws.buffer_all_max).unwrap_or(i32::MAX),
        calendar_name: ws.calendar.as_deref(),
        skip_policy: ws.skip_policy.as_str(),
    };
    // Issue #1157, defect 1b: this row carries BOTH `dag_name` and
    // `workflow_name`, so an `ON CONFLICT (dag_name)` arbiter offers no
    // protection against `harvest_schedules_workflow_name_unique`. The bare
    // (arbiter-less) `DO NOTHING` covers every unique index on the table, so a
    // concurrent writer that claimed either key is absorbed instead of raising.
    // `find_reusable_dag_workflow_schedule` has already released any *corrupt*
    // squatter, so reaching a suppressed insert here means a genuine race.
    diesel::insert_into(harvest_schedules::table)
        .values(&row)
        .on_conflict_do_nothing()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    dsl::harvest_schedules
        .filter(dsl::dag_name.eq(dag_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .ok_or_else(|| {
            // The insert was suppressed and no `dag_name` row exists: another
            // writer holds `workflow_name` right now. Surface it as a named
            // configuration error rather than an opaque unique violation; the
            // per-schedule backoff quiesces the retry.
            HarvestError::Config(format!(
                "schedule registration for dag '{dag_name}' could not insert its row: \
                 workflow_name '{}' is concurrently held by another schedule",
                ws.workflow_name
            ))
        })
}

async fn insert_workflow_schedule_if_missing(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    expr: Option<&str>,
) -> HarvestResult<HarvestSchedule> {
    use crate::schema::harvest_schedules::dsl;

    let row = NewHarvestSchedule {
        id: uuid::Uuid::new_v4(),
        dag_name: None,
        schedule_expr: expr,
        timezone: ws.schedule.timezone_str(),
        catchup: ws.catchup,
        max_active_runs: i32::try_from(ws.max_active_runs).unwrap_or(i32::MAX),
        // is_paused is set on initial insert only; subsequent upserts preserve the
        // current value so that pause/resume state is not accidentally overwritten.
        is_paused: ws.paused,
        workflow_name: Some(&ws.workflow_name),
        workflow_input: Some(ws.input.clone()),
        queue_name: Some(ws.queue_name.as_str()),
        jitter_secs: i64::try_from(ws.jitter.as_secs()).unwrap_or(i64::MAX),
        overlap_policy: ws.overlap_policy.as_str(),
        buffered_runs: serde_json::json!([]),
        buffer_all_max: i32::try_from(ws.buffer_all_max).unwrap_or(i32::MAX),
        calendar_name: ws.calendar.as_deref(),
        skip_policy: ws.skip_policy.as_str(),
    };
    diesel::insert_into(harvest_schedules::table)
        .values(&row)
        .on_conflict(dsl::workflow_name)
        .do_nothing()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    dsl::harvest_schedules
        .filter(dsl::workflow_name.eq(&ws.workflow_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .map_err(crate::error::database_error)
}

async fn find_or_insert_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    expr: Option<&str>,
) -> HarvestResult<HarvestSchedule> {
    if let Some(dag_name) = ws.dag_name.as_deref() {
        // Unified DAG schedules are keyed by dag_name during upgrade from
        // classic schedule rows. Also reuse the short-lived workflow-only
        // representation keyed by workflow_name so upgraded deployments do not
        // trip harvest_schedules_workflow_name_unique before dag_name conflict
        // handling can run.
        if let Some(existing) =
            find_reusable_dag_workflow_schedule(conn, dag_name, &ws.workflow_name).await?
        {
            Ok(existing)
        } else {
            insert_dag_workflow_schedule_if_missing(conn, ws, dag_name, expr).await
        }
    } else {
        // Attempt an atomic insert. The UNIQUE constraint on workflow_name means a
        // concurrent writer will hit DO NOTHING rather than inserting a duplicate.
        insert_workflow_schedule_if_missing(conn, ws, expr).await
    }
}

/// Would the registration UPDATE for `ws` be a no-op against `existing`?
/// (Issue #1157, defect 3.)
///
/// Compares **every column** [`apply_workflow_schedule_update`] writes against
/// the values that update would compute. That covers the changeset, the
/// post-update exhaustion reconciliation (#478), *and* the post-update
/// auto-pause clear (#360). `updated_at` is excluded: the write itself bumps
/// it, so comparing it makes convergence unreachable and reinstates the 1 Hz
/// storm. `is_paused` and its metadata are excluded because the changeset
/// deliberately never writes them (pause/resume owns them).
///
/// Note the contract is "*would the write be a no-op*", which is **broader than
/// the changeset**: the two conditional post-update statements count as writes
/// too. `auto_paused_at` is the one that lives outside the changeset entirely.
///
/// The dangerous direction here is the false positive: a drifted row reported
/// converged is never reconciled again. Every branch therefore fails closed.
/// Anything not provably equal returns `false`. The unit test
/// `every_written_column_is_compared` mutates each column in turn and asserts
/// convergence flips. It catches a column added to the changeset but not here.
#[cfg(test)]
pub(super) fn workflow_schedule_row_is_converged(
    existing: &HarvestSchedule,
    ws: &WorkflowSchedule,
    now: Timestamp,
) -> bool {
    workflow_schedule_row_is_converged_with(existing, ws, now, |stored| stored == Some(&ws.input))
}

/// [`workflow_schedule_row_is_converged`], with the stored input compared by
/// `input_matches` (issue #2043).
///
/// The stored input is an envelope, and each encode makes a new nonce. The
/// caller decodes it inside `input_matches`. The decode runs last, so a row
/// that already drifted in a cheap field costs no decrypt.
pub(super) fn workflow_schedule_row_is_converged_with(
    existing: &HarvestSchedule,
    ws: &WorkflowSchedule,
    now: Timestamp,
    input_matches: impl FnOnce(Option<&serde_json::Value>) -> bool,
) -> bool {
    let expr = schedule_expr(Some(&ws.schedule));
    // A cadence change forces a `next_run_at` recompute, which is by definition
    // a write.
    let schedule_changed = existing.schedule_expr != expr;
    if schedule_changed {
        return false;
    }
    // The update writes `existing.next_run_at.or_else(|| next_run_after(..))`,
    // so a NULL column is only a write when the fallback would actually fill
    // it. `Schedule::Manual` (and an unscheduled DAG) yield `None`, so the
    // column stays NULL. With an `is_none()` check alone, those schedules NEVER
    // converge and rewrite on every 1 Hz tick. That is the storm this check
    // stops.
    if existing.next_run_at.is_none() && next_run_after(Some(&ws.schedule), now).is_some() {
        return false;
    }

    // buffered_runs: the update preserves-and-trims under a buffering policy
    // and clears otherwise. `!schedule_changed` mirrors the changeset's own
    // guard verbatim. It is a tautology after the early return above. It keeps
    // the two blocks textually identical if that return is ever relaxed.
    let is_buffering_policy = !schedule_changed
        && matches!(
            ws.overlap_policy,
            OverlapPolicy::BufferOne | OverlapPolicy::BufferAll
        );
    let desired_buffered = if is_buffering_policy {
        let cap = if ws.overlap_policy == OverlapPolicy::BufferOne {
            1usize
        } else {
            usize::try_from(ws.buffer_all_max.max(1)).unwrap_or(usize::MAX)
        };
        let mut existing_buffered = parse_buffered_runs(&existing.buffered_runs);
        existing_buffered.truncate(cap);
        buffered_runs_to_json(&existing_buffered)
    } else {
        serde_json::json!([])
    };
    if existing.buffered_runs != desired_buffered {
        return false;
    }

    // `dag_name` is `ws.dag_name.or(existing.dag_name)`, so a workflow-only
    // registration adopting a row that already carries a dag_name is converged.
    let desired_dag_name = ws.dag_name.as_deref().or(existing.dag_name.as_deref());
    if existing.dag_name.as_deref() != desired_dag_name {
        return false;
    }

    let desired_catchup = ws
        .catchup_policy
        .map_or(ws.catchup, crate::policy::CatchupPolicy::is_catchup_enabled);
    let (desired_catchup_policy, desired_catchup_window) = ws
        .catchup_policy
        .map_or((None, None), |p| (p.to_db_columns().0, p.to_db_columns().1));
    let desired_retry_policy = ws
        .retry_policy
        .as_ref()
        .and_then(|p| serde_json::to_value(p).ok());

    // #360's post-update clear: when the failure limit is disabled, the update
    // NULLs `auto_paused_at`. That statement lives OUTSIDE the changeset, so a
    // changeset-shaped comparison cannot see it. It is the one write whose
    // omission is a genuine false positive. A crash can tear the two
    // autocommit statements on the non-transactional
    // `register_workflow_schedules` path. That leaves a row
    // `(consecutive_failure_limit = NULL, auto_paused_at = Some(_))`, which
    // then reads as converged forever. The auto-pause never lifts, and the
    // schedule stays silently disabled with no log and no metric.
    let limit_disabled = ws.consecutive_failure_limit.is_none_or(|n| n == 0);
    if limit_disabled && existing.auto_paused_at.is_some() {
        return false;
    }

    let converged = existing.timezone == ws.schedule.timezone_str()
        && existing.catchup == desired_catchup
        && existing.max_active_runs == i32::try_from(ws.max_active_runs).unwrap_or(i32::MAX)
        && existing.workflow_name.as_deref() == Some(ws.workflow_name.as_str())
        && existing.queue_name.as_deref() == Some(ws.queue_name.as_str())
        && existing.jitter_secs == i64::try_from(ws.jitter.as_secs()).unwrap_or(i64::MAX)
        && existing.overlap_policy == ws.overlap_policy.as_str()
        && existing.buffer_all_max == i32::try_from(ws.buffer_all_max).unwrap_or(i32::MAX)
        && existing.calendar_name.as_deref() == ws.calendar.as_deref()
        && existing.skip_policy == ws.skip_policy.as_str()
        && existing.consecutive_failure_limit
            == ws
                .consecutive_failure_limit
                .map(|n| i32::try_from(n).unwrap_or(i32::MAX))
        && existing.end_at == ws.end_at
        && existing.max_runs == ws.max_runs.map(|n| i32::try_from(n).unwrap_or(i32::MAX))
        && existing.catchup_policy.as_deref() == desired_catchup_policy
        && existing.catchup_window_secs == desired_catchup_window
        && existing.retry_policy == desired_retry_policy
        && input_matches(existing.workflow_input.as_ref());
    if !converged {
        return false;
    }

    // The registration pass also reconciles #478 exhaustion after the UPDATE.
    // A row still needing that reconciliation is not converged.
    exhaustion_reconciliation_is_noop(existing, ws, now)
}

/// Would the #478 exhaustion reconciliation that follows the registration
/// UPDATE write anything? Mirrors the branch structure of the block in
/// [`apply_workflow_schedule_update`] and errs toward "would write".
pub(super) fn exhaustion_reconciliation_is_noop(
    existing: &HarvestSchedule,
    ws: &WorkflowSchedule,
    now: Timestamp,
) -> bool {
    if existing.exhausted_at.is_some() {
        let end_at_ok = ws.end_at.is_none_or(|new_end| {
            if matches!(ws.schedule, crate::policy::Schedule::Manual) {
                return now < new_end;
            }
            next_run_after(Some(&ws.schedule), now).is_some_and(|next| next < new_end)
        });
        let max_runs_ok = ws.max_runs.is_none_or(|max| {
            i64::from(existing.runs_started) < i64::from(i32::try_from(max).unwrap_or(i32::MAX))
        });
        // Would clear exhaustion → a write.
        !(end_at_ok && max_runs_ok)
    } else {
        let max_runs_now_violated = ws.max_runs.is_some_and(|max| {
            let max_i32 = i32::try_from(max).unwrap_or(i32::MAX);
            max_i32 > 0 && existing.runs_started >= max_i32
        });
        let end_at_now_violated = ws.end_at.is_some_and(|new_end| {
            if matches!(ws.schedule, crate::policy::Schedule::Manual) {
                return now >= new_end;
            }
            if existing.next_run_at.is_some_and(|t| t < new_end) {
                return false;
            }
            next_run_after(Some(&ws.schedule), now).is_none_or(|next| next >= new_end)
        });
        // Would transition to exhausted → a write.
        !(max_runs_now_violated || end_at_now_violated)
    }
}

/// Would the classic-DAG registration UPDATE be a no-op against `existing`?
/// (Issue #1157, defect 3.)
///
/// Mirrors the changeset in [`upsert_schedule`](super::dag_schedule::upsert_schedule). With `unified-dag-execution`
/// on, *both* this pass and the workflow-schedule pass reconcile every DAG.
/// Skipping converged writes here removes half the no-op UPDATE volume.
pub(super) fn dag_schedule_row_is_converged(
    existing: &HarvestSchedule,
    dag: &RegisteredDag,
    now: Timestamp,
) -> bool {
    let expr = schedule_expr(dag.schedule.as_ref());
    let schedule_changed = existing.schedule_expr != expr;
    if schedule_changed {
        return false;
    }
    // See the sibling note in `workflow_schedule_row_is_converged`. An
    // *unscheduled* DAG (`schedule: None`) has `next_run_at` permanently NULL.
    // `register_schedules_for_shard` iterates every DAG in the catalog. With
    // an `is_none()` guard alone, trigger-only DAGs (often most of a catalog)
    // rewrite on every tick, which guts the fix.
    if existing.next_run_at.is_none() && next_run_after(dag.schedule.as_ref(), now).is_some() {
        return false;
    }

    // `!schedule_changed` mirrors the changeset's guard verbatim; see the
    // sibling note in `workflow_schedule_row_is_converged`.
    let is_buffering_policy = !schedule_changed
        && matches!(
            dag.overlap_policy,
            OverlapPolicy::BufferOne | OverlapPolicy::BufferAll
        );
    let desired_buffered = if is_buffering_policy {
        let cap = if dag.overlap_policy == OverlapPolicy::BufferOne {
            1usize
        } else {
            usize::try_from(dag.buffer_all_max.max(1)).unwrap_or(usize::MAX)
        };
        let mut existing_buffered = parse_buffered_runs(&existing.buffered_runs);
        existing_buffered.truncate(cap);
        buffered_runs_to_json(&existing_buffered)
    } else {
        serde_json::json!([])
    };

    existing.timezone == dag.schedule.as_ref().map_or("UTC", Schedule::timezone_str)
        && existing.catchup == dag.catchup
        && existing.catchup_policy.is_none()
        && existing.catchup_window_secs.is_none()
        && existing.max_active_runs == i32::try_from(dag.max_active_runs).unwrap_or(i32::MAX)
        && existing.dag_name.as_deref() == Some(dag.name.as_str())
        && existing.jitter_secs == i64::try_from(dag.jitter.as_secs()).unwrap_or(i64::MAX)
        && existing.overlap_policy == dag.overlap_policy.as_str()
        && existing.buffer_all_max == i32::try_from(dag.buffer_all_max).unwrap_or(i32::MAX)
        && existing.buffered_runs == desired_buffered
}

/// A copy of `ws` whose input is ready to store (issue #2043).
///
/// Every write of `harvest_schedules.workflow_input` goes through this copy.
pub(super) fn schedule_for_storage(
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<WorkflowSchedule> {
    let mut stored = ws.clone();
    stored.input = codecs.encode_column(&ws.input)?;
    Ok(stored)
}

/// Fail before any destructive step when the stored input cannot decode
/// (issue #2043).
///
/// The overlap policies that cancel or terminate a run do so before the new run
/// starts. A fire whose input does not decode starts nothing, so it must also
/// disturb nothing.
pub(super) fn ensure_schedule_input_decodes(
    schedule: &HarvestSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    schedule
        .workflow_input
        .as_ref()
        .map_or(Ok(()), |stored| codecs.decode_column(stored).map(drop))
}

/// Whether the stored schedule input equals the configured one (issue #2043).
///
/// Each encode makes a new nonce, so the probe cannot compare stored bytes. It
/// decodes the stored cell and compares the plaintext.
///
/// A cell that does not decode reads as drift. Registration then writes the
/// configured input over it. That heals a row whose key is gone. It also
/// replaces the stored input, so the function logs a warning with no payload
/// text.
///
/// With column encoding on and a codec that encrypts, an input stored in clear
/// reads as drift too. Registration then stores it encoded. The sweep never
/// does that.
pub(super) fn stored_schedule_input_matches(
    stored: Option<&serde_json::Value>,
    schedule_id: uuid::Uuid,
    configured: &serde_json::Value,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> bool {
    let Some(stored) = stored else {
        return false;
    };
    // The identity codec stores a value in clear, so it never drifts.
    let encrypts = codecs.column_encoding()
        && codecs
            .active_codec_id()
            .is_some_and(|codec_id| codec_id != "identity");
    if encrypts && !crate::payload_codec::is_codec_envelope(stored) {
        return false;
    }
    match codecs.decode_column(stored) {
        Ok(value) => value == *configured,
        Err(error) => {
            tracing::warn!(
                schedule_id = %schedule_id,
                error_kind = crate::codec_rotation::sweep_error_kind(&error),
                "schedule input could not be decoded; registration replaces it"
            );
            false
        }
    }
}

#[allow(clippy::too_many_lines)]
pub(super) async fn upsert_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<HarvestSchedule> {
    let expr = schedule_expr(Some(&ws.schedule));
    // A converged row needs no write and so no encode (issue #2043).
    if let Some(converged) = find_converged_workflow_schedule(conn, ws, codecs).await? {
        return Ok(converged);
    }
    let stored_ws = schedule_for_storage(ws, codecs)?;
    let existing = find_or_insert_workflow_schedule(conn, &stored_ws, expr.as_deref()).await?;
    // Issue #1157, defect 3: a row that already says exactly what registration
    // would write needs no write. This also covers the public/API entry points
    // (`register_workflow_schedules`), not just the tick.
    if workflow_schedule_row_is_converged_with(&existing, ws, Timestamp::now(), |stored| {
        stored_schedule_input_matches(stored, existing.id, &ws.input, codecs)
    }) {
        return Ok(existing);
    }
    match apply_workflow_schedule_update(conn, &stored_ws, &existing, false).await? {
        AppliedScheduleUpdate::Updated(row) => Ok(*row),
        // Unreachable: the unguarded (guard_live_fire_claim = false) path never
        // skips. Kept as an error rather than a panic for defensive robustness.
        AppliedScheduleUpdate::SkippedLiveClaim => Err(crate::error::database_error(
            "schedule upsert unexpectedly skipped by fire-claim guard",
        )),
    }
}
