//! In-place updates of workflow schedules and of code-declared overrides.

use crate::schema::harvest_schedules_ext;
use crate::table_split::SetExt;
use jiff_diesel::ToDiesel;
use std::time::Duration;

use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel::{BoolExpressionMethods, ExpressionMethods};
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

use crate::error::{HarvestError, HarvestResult};
use crate::models::HarvestSchedule;
use crate::policy::{OverlapPolicy, Schedule, WorkflowSchedule};
use crate::schedule_patch::WorkflowSchedulePatch;

use super::cadence::next_run_after;
use super::cadence::schedule_expr;
use super::fire_id::parse_schedule_from_expr;
use super::overlap::buffered_runs_to_json;
use super::overlap::parse_buffered_runs;
use super::registration::wait_for_registration_lock;
use super::schedule_rows::schedule_for_storage;

/// Result of [`apply_workflow_schedule_update`].
#[derive(Debug)]
pub(super) enum AppliedScheduleUpdate {
    /// The row was updated; the re-selected row is returned.
    Updated(Box<HarvestSchedule>),
    /// `guard_live_fire_claim` was set and the row currently holds a live
    /// (unexpired) #350 fire claim — nothing was written.
    SkippedLiveClaim,
}

/// Shared in-place UPDATE body for an existing `harvest_schedules` row.
///
/// Single source of truth for the update semantics of two callers. They are
/// the startup/registration upsert ([`upsert_workflow_schedule`](super::schedule_rows::upsert_workflow_schedule)) and the
/// operator PATCH path ([`update_workflow_schedule`], issue #771). The rules:
///
/// - `next_run_at` recompute on cadence change only.
/// - Buffered-runs preservation/trim rules (#241).
/// - Legacy `catchup` bool mirroring (#484).
/// - Exhaustion reconciliation in both directions (#478).
/// - The `auto_paused_at` clear rule (#360).
///
/// With `guard_live_fire_claim` the main UPDATE also requires
/// `fire_claim_token IS NULL OR fire_claimed_until < NOW()` (issue #350).
/// A scheduler replica can hold a live claim on the row while a fire is in
/// flight. Then nothing is written and `SkippedLiveClaim` is returned, so an
/// edit never races an in-flight fire. The upsert path passes `false`, which
/// keeps its pre-existing unconditional-update behavior.
#[allow(clippy::too_many_lines)]
pub(super) async fn apply_workflow_schedule_update(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    existing: &HarvestSchedule,
    guard_live_fire_claim: bool,
) -> HarvestResult<AppliedScheduleUpdate> {
    use crate::schema::harvest_schedules::dsl;

    let now = Timestamp::now();
    let expr = schedule_expr(Some(&ws.schedule));
    let dag_name = ws.dag_name.as_deref().or(existing.dag_name.as_deref());

    // Recalculate next_run_at: reset on schedule-expression change, preserve otherwise.
    let schedule_changed = existing.schedule_expr != expr;
    let next_run_at = if schedule_changed {
        next_run_after(Some(&ws.schedule), now)
    } else {
        existing
            .next_run_at
            .or_else(|| next_run_after(Some(&ws.schedule), now))
    };
    // is_paused is deliberately excluded — it is managed via pause/resume, not here.
    // buffered_runs: preserved only when the policy is still buffering AND the cadence
    // has not changed. Also trim to the new effective cap. Then a tightened policy
    // (BufferAll→BufferOne, or a lower buffer_all_max) never lets the drain
    // dispatch more slots than the updated configuration permits.
    let is_buffering_policy = matches!(
        ws.overlap_policy,
        OverlapPolicy::BufferOne | OverlapPolicy::BufferAll
    );
    let new_buffered_runs = if is_buffering_policy && !schedule_changed {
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
    let changeset = (
        dsl::schedule_expr.eq(expr),
        dsl::timezone.eq(ws.schedule.timezone_str()),
        // Mirror the effective catchup policy into the legacy `catchup` bool.
        // API responses and any rollback/older reader of only that column then
        // see the decision the policy columns encode (issue #484 / #1220).
        // When no policy is set the caller's explicit `catchup` bool is
        // preserved.
        dsl::catchup.eq(ws
            .catchup_policy
            .map_or(ws.catchup, crate::policy::CatchupPolicy::is_catchup_enabled)),
        dsl::max_active_runs.eq(i32::try_from(ws.max_active_runs).unwrap_or(i32::MAX)),
        dsl::dag_name.eq(dag_name),
        dsl::workflow_name.eq(Some(ws.workflow_name.as_str())),
        SetExt(harvest_schedules_ext::workflow_input.eq(Some(ws.input.clone()))),
        dsl::queue_name.eq(Some(ws.queue_name.as_str())),
        dsl::updated_at.eq(now.to_diesel()),
        dsl::next_run_at.eq(next_run_at.to_diesel()),
        dsl::jitter_secs.eq(i64::try_from(ws.jitter.as_secs()).unwrap_or(i64::MAX)),
        dsl::overlap_policy.eq(ws.overlap_policy.as_str()),
        dsl::buffer_all_max.eq(i32::try_from(ws.buffer_all_max).unwrap_or(i32::MAX)),
        dsl::buffered_runs.eq(new_buffered_runs),
        dsl::calendar_name.eq(ws.calendar.as_deref()),
        dsl::skip_policy.eq(ws.skip_policy.as_str()),
        dsl::consecutive_failure_limit.eq(ws
            .consecutive_failure_limit
            .map(|n| i32::try_from(n).unwrap_or(i32::MAX))),
        dsl::end_at.eq(ws.end_at.to_diesel()),
        dsl::max_runs.eq(ws.max_runs.map(|n| i32::try_from(n).unwrap_or(i32::MAX))),
        // Catchup policy columns (issue #484).
        SetExt(
            harvest_schedules_ext::catchup_policy
                .eq(ws.catchup_policy.and_then(|p| p.to_db_columns().0)),
        ),
        SetExt(
            harvest_schedules_ext::catchup_window_secs
                .eq(ws.catchup_policy.and_then(|p| p.to_db_columns().1)),
        ),
        SetExt(
            harvest_schedules_ext::retry_policy.eq(ws
                .retry_policy
                .as_ref()
                .and_then(|p| serde_json::to_value(p).ok())),
        ),
    );
    if guard_live_fire_claim {
        // Anti-race with the scheduler tick (issue #350 / #771 AC7): refuse to
        // rewrite a row whose fire claim is currently live. The tick's claim
        // UPDATE and its finalize both evaluate claim expiry against the DB
        // clock (`NOW()`). So this guard uses `diesel::dsl::now`, not the app
        // clock. A skewed API host must never judge a claim expired that the
        // #350 machinery still considers live (or vice versa).
        //
        // The guard can pass because the claim has *expired*: a crashed or
        // straggling replica left a stale token behind. The token is then also
        // nulled here. A straggler fire's finalize UPDATEs are guarded by
        // `fire_claim_token = $its_token`. Fencing the token makes a late
        // finalize match zero rows, so it never clobbers the edited
        // `next_run_at`/`buffered_runs` with old-spec values. A peer replica's
        // claim-steal performs exactly this fencing.
        let rows_updated = diesel::update(
            dsl::harvest_schedules.find(existing.id).filter(
                dsl::fire_claim_token
                    .is_null()
                    .or(dsl::fire_claimed_until.lt(diesel::dsl::now)),
            ),
        )
        .set((
            changeset,
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        if rows_updated == 0 {
            return Ok(AppliedScheduleUpdate::SkippedLiveClaim);
        }
    } else {
        diesel::update(dsl::harvest_schedules.find(existing.id))
            .set(changeset)
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }

    // Clear exhausted state when the operator updates limits so that future runs are
    // again possible (issue #478). A schedule exhausted by end_at is no longer
    // exhausted if end_at is extended or removed; similarly for max_runs.
    // The main UPDATE above already resets next_run_at via the or_else fallback
    // (existing.next_run_at was NULL → fresh next_run_after computation). Only
    // exhausted_at / exhausted_reason need a reset here.
    if existing.exhausted_at.is_some() {
        // For end_at: "limit removed" or "there is a valid next slot strictly before
        // the new end_at". Checking `end_at > now` is not sufficient. A schedule
        // can be legitimately exhausted before the cutoff wall-time when its last
        // valid slot is already dispatched (next_run_after >= end_at). Clear
        // exhaustion only when the schedule expression produces a new firing
        // inside the new window.
        // Special case: Manual schedules have no automatic next slot (next_run_after
        // returns None). So treat them as ok while the wall clock has not reached
        // the cutoff. Manual triggers are still allowed until end_at.
        let end_at_ok = ws.end_at.is_none_or(|new_end| {
            if matches!(ws.schedule, crate::policy::Schedule::Manual) {
                return now < new_end;
            }
            next_run_after(Some(&ws.schedule), now).is_some_and(|next| next < new_end)
        });
        let max_runs_ok = ws.max_runs.is_none_or(|max| {
            i64::from(existing.runs_started) < i64::from(i32::try_from(max).unwrap_or(i32::MAX))
        });
        if end_at_ok && max_runs_ok {
            diesel::update(dsl::harvest_schedules.find(existing.id))
                .set((
                    dsl::exhausted_at.eq(None::<crate::time::sql::SqlTimestamp>),
                    dsl::exhausted_reason.eq(None::<String>),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
        }
    } else {
        // Active schedule: if the new limits are already violated, transition to
        // exhausted immediately rather than waiting for the next due tick (issue #478).
        // Take a max_runs lowered to the current runs_started, or an end_at moved
        // before next_run_at. Such a schedule must not linger as
        // active-but-never-runnable until the next tick processes it.
        let max_runs_now_violated = ws.max_runs.is_some_and(|max| {
            let max_i32 = i32::try_from(max).unwrap_or(i32::MAX);
            max_i32 > 0 && existing.runs_started >= max_i32
        });
        let end_at_now_violated = ws.end_at.is_some_and(|new_end| {
            // Manual schedules have no automatic next slot; only exhaust when the
            // wall clock has already reached the cutoff so manual triggers remain
            // possible until then.
            if matches!(ws.schedule, crate::policy::Schedule::Manual) {
                return now >= new_end;
            }
            // Preserve any overdue existing next_run_at that is still within the
            // window (e.g. downtime left next_run_at=10:00, end_at=10:30, now=11:00).
            // The scheduler must process that slot before we can declare exhaustion.
            if existing.next_run_at.is_some_and(|t| t < new_end) {
                return false;
            }
            next_run_after(Some(&ws.schedule), now).is_none_or(|next| next >= new_end)
        });
        if max_runs_now_violated || end_at_now_violated {
            let reason: &str = if max_runs_now_violated {
                "max_runs_exhausted"
            } else {
                "end_at_reached"
            };
            diesel::update(
                dsl::harvest_schedules
                    .find(existing.id)
                    .filter(dsl::exhausted_at.is_null()),
            )
            .set((
                dsl::exhausted_at.eq(Some(now).to_diesel()),
                dsl::exhausted_reason.eq(Some(reason)),
                dsl::next_run_at.eq(None::<crate::time::sql::SqlTimestamp>),
                dsl::updated_at.eq(now.to_diesel()),
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
        }
    }

    // Clear auto_paused_at only when disabling the feature (limit = None or Some(0)).
    // A positive limit leaves the DB value untouched. A redeployment upsert then
    // never overwrites a concurrent failure-counter auto-pause, which the worker
    // completion path sets.
    let limit_disabled = ws.consecutive_failure_limit.is_none_or(|n| n == 0);
    if limit_disabled {
        diesel::update(dsl::harvest_schedules.find(existing.id))
            .set(dsl::auto_paused_at.eq(None::<crate::time::sql::SqlTimestamp>))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }

    let row = dsl::harvest_schedules
        .find(existing.id)
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(AppliedScheduleUpdate::Updated(Box::new(row)))
}

/// Typed outcome of [`update_workflow_schedule`].
#[derive(Debug)]
pub enum ScheduleUpdateOutcome {
    /// The row was updated in place; the re-selected row is returned
    /// (boxed: the row is much larger than the other variants).
    Updated(Box<HarvestSchedule>),
    /// No `harvest_schedules` row with the given id exists on this shard.
    NotFound,
    /// The row is a DAG schedule (`dag_name IS NOT NULL`) — DAG schedules
    /// are owned by `PATCH /dags/{dag_name}`, not this updater.
    DagSchedule,
    /// A scheduler replica currently holds a live (unexpired) #350 fire
    /// claim on the row — the fire is in flight. Nothing was written; retry
    /// shortly (the claim lease is bounded at ~30 s).
    ClaimLive,
}

/// Merge a [`WorkflowSchedulePatch`] over an existing `harvest_schedules` row
/// into the full [`WorkflowSchedule`] the shared update body consumes.
///
/// Only fields present in the patch change. Everything else round-trips from
/// the stored row. `schedule_expr` is re-parsed with the tick loop's lenient
/// rules, so an unparseable/NULL expression becomes `Schedule::Manual`.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the row has no `workflow_name` (not
/// a workflow schedule). Also returns it when the patch leaves `retry_policy`
/// untouched but the stored JSON does not deserialize as a `RetryPolicy`. The
/// loud error beats a silent drop of the stored policy to NULL on an unrelated
/// edit. Repair the row by explicitly setting or clearing the policy.
///
/// # Jitter
///
/// The default fire jitter applies on create only (issue #1792). The stored
/// row does not record whether its `jitter_secs` came from the default or
/// from an explicit request. The merge therefore never re-derives jitter: a
/// patch that changes `schedule` keeps the stored jitter unless the same
/// patch sets `jitter`. A value equality check against the old cadence's
/// default cannot tell an explicit `jitter_secs: 0` from the interval default.
/// Such a check would turn that opt-out into 10 s on a move to a five-field
/// cron. That breaks the partial-update contract.
pub(super) fn merge_schedule_patch(
    existing: &HarvestSchedule,
    patch: &WorkflowSchedulePatch,
) -> HarvestResult<WorkflowSchedule> {
    let workflow_name = existing.workflow_name.clone().ok_or_else(|| {
        HarvestError::Config(format!(
            "schedule {} has no workflow_name; not a workflow schedule",
            existing.id
        ))
    })?;
    let existing_schedule = existing
        .schedule_expr
        .as_deref()
        .and_then(parse_schedule_from_expr)
        .unwrap_or(Schedule::Manual);
    // Reconstruct the stored catchup policy without the legacy-bool fallback.
    // A NULL policy column stays None. An unrelated patch then never converts
    // a legacy-bool row into an explicit-policy row.
    let existing_catchup_policy = existing.catchup_policy.as_deref().map(|_| {
        crate::policy::CatchupPolicy::from_db(
            existing.catchup_policy.as_deref(),
            existing.catchup_window_secs,
            existing.catchup,
        )
    });
    // When the patch does not touch `retry_policy`, the stored JSON must
    // round-trip through the typed struct, because the shared update body
    // re-serializes it. A stored value that fails to deserialize is an error.
    // An unrelated patch must not silently drop it to NULL. The operator
    // repairs the row by explicitly setting or clearing `retry_policy`.
    let merged_retry_policy: Option<crate::policy::RetryPolicy> = match patch.retry_policy.as_ref()
    {
        Some(new) => new.clone(),
        None => match existing.retry_policy.as_ref() {
            Some(stored) => Some(serde_json::from_value(stored.clone()).map_err(|e| {
                HarvestError::Config(format!(
                    "stored retry_policy for schedule {} is not a valid RetryPolicy ({e}); \
                         set or clear retry_policy explicitly in the patch to repair it",
                    existing.id
                ))
            })?),
            None => None,
        },
    };

    let jitter = patch
        .jitter
        .unwrap_or_else(|| Duration::from_secs(u64::try_from(existing.jitter_secs).unwrap_or(0)));
    Ok(WorkflowSchedule {
        workflow_name,
        dag_name: None,
        schedule: patch.schedule.clone().unwrap_or(existing_schedule),
        input: patch
            .input
            .clone()
            .or_else(|| existing.workflow_input.clone())
            .unwrap_or(serde_json::Value::Null),
        catchup: patch.catchup.unwrap_or(existing.catchup),
        max_active_runs: patch
            .max_active_runs
            .unwrap_or_else(|| u32::try_from(existing.max_active_runs).unwrap_or(0)),
        // Not consulted by the shared update body (pause state is managed via
        // pause/resume) — carried through for completeness only.
        paused: existing.is_paused,
        queue_name: patch
            .queue_name
            .clone()
            .or_else(|| existing.queue_name.clone())
            .unwrap_or_else(|| "default".to_string()),
        jitter,
        overlap_policy: patch
            .overlap_policy
            .unwrap_or_else(|| OverlapPolicy::from_db(&existing.overlap_policy)),
        buffer_all_max: patch
            .buffer_all_max
            .unwrap_or_else(|| u32::try_from(existing.buffer_all_max).unwrap_or(0)),
        // Not persisted on harvest_schedules; nothing to preserve.
        execution_timeout: None,
        // Not persisted on harvest_schedules; nothing to preserve (issue #617).
        chain_execution_timeout: None,
        calendar: patch
            .calendar
            .as_ref()
            .map_or_else(|| existing.calendar_name.clone(), Clone::clone),
        skip_policy: patch
            .skip_policy
            .unwrap_or_else(|| crate::policy::SkipPolicy::from_db(&existing.skip_policy)),
        consecutive_failure_limit: patch.consecutive_failure_limit.unwrap_or_else(|| {
            existing
                .consecutive_failure_limit
                .map(|n| u32::try_from(n).unwrap_or(0))
        }),
        end_at: patch.end_at.unwrap_or(existing.end_at),
        // Normalize 0 → None on both arms: callers passing max_runs=0 intend
        // "no limit" (mirrors the create path).
        max_runs: patch.max_runs.map_or_else(
            || {
                existing
                    .max_runs
                    .and_then(|n| u32::try_from(n).ok())
                    .filter(|&n| n > 0)
            },
            |new| new.filter(|&n| n > 0),
        ),
        catchup_policy: patch.catchup_policy.unwrap_or(existing_catchup_policy),
        retry_policy: merged_retry_policy,
        // Not persisted on harvest_schedules — it is a registration-time signal
        // consumed by `register_workflow_schedules_for_shard`, re-applied from
        // the builder on every startup. A reloaded/patched row defaults to the
        // single-shard behaviour (issue #796).
        all_writable_shards: false,
    })
}

/// Apply a partial in-place update to an existing workflow schedule row,
/// keyed by its `harvest_schedules.id` (issue #771).
///
/// The row's identity (`schedule_id`) is never changed — #488 carryover
/// lineage, the `sched:{schedule_id}:…` workflow-id namespace, and #534 run
/// history all keep resolving. Pause state, pause metadata, `runs_started`,
/// `last_run_at`, and `consecutive_failure_count` are preserved.
///
/// The merged spec is validated before any write and the whole operation
/// runs in a single transaction, so a rejected patch writes nothing.
/// `next_run_at` is recomputed anchored at now only when the effective
/// schedule expression actually changed (mirroring the registration upsert);
/// otherwise the pending value is preserved.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the merged spec fails validation
/// (invalid cron expression, unknown timezone, zero interval, interval over
/// `MAX_INTERVAL_PERIOD`) and [`HarvestError::Database`] on connection/query failure. Row-state
/// conditions (missing row, DAG row, live fire claim) are reported through
/// [`ScheduleUpdateOutcome`], not errors.
pub async fn update_workflow_schedule(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    patch: &WorkflowSchedulePatch,
) -> HarvestResult<ScheduleUpdateOutcome> {
    update_workflow_schedule_with_codecs(
        conn,
        schedule_id,
        patch,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`update_workflow_schedule`], storing a patched input through `codecs`
/// (issue #2043).
///
/// An input the patch leaves out keeps its stored form.
///
/// # Errors
///
/// As [`update_workflow_schedule`]. Also fails when the new input does not
/// encode.
pub async fn update_workflow_schedule_with_codecs(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    patch: &WorkflowSchedulePatch,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<ScheduleUpdateOutcome> {
    use crate::schema::harvest_schedules::dsl;
    use diesel_async::AsyncConnection;

    Box::pin(conn.transaction(async |conn| {
        // FOR UPDATE: serialize this PATCH against a concurrent scheduler
        // tick (whose claim/advance/finalize UPDATEs take the row lock)
        // and against peer PATCHes. Without the lock, a full
        // claim→advance→clear-claim cycle can commit between this SELECT and
        // the guarded UPDATE below. The merge then writes back stale values:
        // `next_run_at` (re-arming an already-fired slot → double fire),
        // `buffered_runs`, and the `runs_started` basis for the #478
        // exhaustion reconciliation. Two concurrent PATCHes likewise silently
        // lose one side's fields.
        let existing: Option<HarvestSchedule> = dsl::harvest_schedules
            .find(schedule_id)
            .select(HarvestSchedule::as_select())
            .for_update()
            .first(conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?;
        let Some(existing) = existing else {
            return Ok(ScheduleUpdateOutcome::NotFound);
        };
        if existing.dag_name.is_some() || existing.workflow_name.is_none() {
            return Ok(ScheduleUpdateOutcome::DagSchedule);
        }

        // Encode the new input only now. A missing row and a DAG row return
        // their outcome first, so a down encoder changes neither (issue #2043).
        let mut stored_patch = patch.clone();
        stored_patch.input = codecs.encode_column_opt(patch.input.as_ref())?;

        // Validate the MERGED spec (e.g. new cron + existing timezone)
        // before any write; a Config error rolls the transaction back.
        let merged = merge_schedule_patch(&existing, &stored_patch)?;
        crate::policy::validate_schedule(&merged.schedule).map_err(HarvestError::Config)?;
        // The merge keeps the stored jitter on a cadence change (issue #1792).
        // The new cadence must still hold it.
        crate::policy::validate_jitter(&merged.schedule, merged.jitter)
            .map_err(HarvestError::Config)?;

        match apply_workflow_schedule_update(conn, &merged, &existing, true).await? {
            AppliedScheduleUpdate::Updated(row) => Ok(ScheduleUpdateOutcome::Updated(row)),
            AppliedScheduleUpdate::SkippedLiveClaim => {
                // 0 rows can also mean the row vanished between our SELECT
                // and UPDATE (concurrent delete) — distinguish it.
                let still_exists: bool = diesel::select(diesel::dsl::exists(
                    dsl::harvest_schedules.find(schedule_id),
                ))
                .get_result(conn)
                .await
                .map_err(crate::error::database_error)?;
                if still_exists {
                    Ok(ScheduleUpdateOutcome::ClaimLive)
                } else {
                    Ok(ScheduleUpdateOutcome::NotFound)
                }
            }
        }
    }))
    .await
}

/// A change to the override of one code-declared workflow schedule
/// (issue #2386).
#[derive(Debug, Clone, Copy)]
pub struct WorkflowOverrideRequest<'a> {
    /// The `harvest_schedules.id` of the row.
    pub schedule_id: uuid::Uuid,
    /// The code value of the schedule, as the builder declares it.
    pub code: &'a WorkflowSchedule,
    /// The fields to set. The store encodes `input` with the codecs.
    pub patch: &'a WorkflowSchedulePatch,
    /// Delete the stored override before `patch` merges.
    pub clear: bool,
    /// The actor that makes the change.
    pub actor: &'a str,
    /// The operator's stated reason, if any.
    pub reason: Option<&'a str>,
}

/// The result of [`update_code_declared_workflow_schedule`].
#[derive(Debug)]
pub struct WorkflowOverrideUpdate {
    /// The row outcome, as for [`update_workflow_schedule`].
    pub outcome: ScheduleUpdateOutcome,
    /// The stored override after the call. `None` when no field is left.
    pub stored: Option<crate::schedule_override::WorkflowScheduleOverride>,
}

/// Change the override of a code-declared workflow schedule (issue #2386).
///
/// The tick converges a code-declared row to its code value. So an in-place
/// edit through [`update_workflow_schedule`] lasts one tick. This call stores
/// the change as an override instead, and the tick applies it before it
/// converges the row. The precedence is override, then code.
///
/// The call converges the row in the same transaction, so the returned row
/// shows the effective value. It writes nothing when the merged value fails
/// validation, and nothing when a live fire claim holds the row. The guard
/// and the `next_run_at` rules are those of [`update_workflow_schedule`].
///
/// `codecs` encodes the input of the row and of the override, and decodes
/// the stored override input. So the next fire takes the new input, and the
/// stored input is ciphertext under an active codec.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the row belongs to another workflow,
/// when the merged value is invalid, or when the stored override input does
/// not decode. A clear never decodes it. Returns [`HarvestError::Database`]
/// on a failed read or write.
pub async fn update_code_declared_workflow_schedule(
    conn: &mut AsyncPgConnection,
    request: &WorkflowOverrideRequest<'_>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<WorkflowOverrideUpdate> {
    use crate::schedule_override as overrides;
    use crate::schema::harvest_schedules::dsl;
    use diesel_async::AsyncConnection;

    let workflow_name = request.code.workflow_name.as_str();
    Box::pin(conn.transaction(async |conn| {
        // A scheduler pass that holds this lock finishes its write first. A
        // later pass sees the new fingerprint and does not undo this change.
        // The pass takes this lock before the row lock, so this call does too.
        wait_for_registration_lock(conn).await?;
        // FOR UPDATE, as in `update_workflow_schedule_with_codecs`: it orders
        // this change against a fire of the same row.
        let existing: Option<HarvestSchedule> = dsl::harvest_schedules
            .find(request.schedule_id)
            .select(HarvestSchedule::as_select())
            .for_update()
            .first(conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?;
        let Some(existing) = existing else {
            return Ok(WorkflowOverrideUpdate {
                outcome: ScheduleUpdateOutcome::NotFound,
                stored: None,
            });
        };
        if existing.dag_name.is_some() || existing.workflow_name.is_none() {
            return Ok(WorkflowOverrideUpdate {
                outcome: ScheduleUpdateOutcome::DagSchedule,
                stored: None,
            });
        }
        if existing.workflow_name.as_deref() != Some(workflow_name) {
            return Err(HarvestError::Config(format!(
                "schedule {} belongs to workflow {:?}, not to '{workflow_name}'",
                existing.id, existing.workflow_name
            )));
        }

        // The row lock above already orders two patches of this schedule.
        // The override lock keeps the read-modify-write sound on its own.
        // A clear never decodes the stored row, so it also removes a row that
        // no longer decodes. A new input never decodes the old one.
        let stored = if request.clear {
            overrides::lock_workflow_override_row(conn, workflow_name).await?;
            None
        } else if request.patch.input.is_some() {
            overrides::lock_workflow_override_without_input(conn, workflow_name).await?
        } else {
            overrides::lock_workflow_override(conn, workflow_name, codecs).await?
        };
        let base = stored
            .as_ref()
            .map(|value| value.fields.clone())
            .unwrap_or_default();
        let merged = overrides::merge_workflow_fields(request.patch, &base);
        let effective = overrides::validate_effective_workflow(request.code, &merged)?;

        // The row update runs first. On a live claim it writes nothing, so
        // the override is not stored either and the caller can retry.
        let stored_ws = schedule_for_storage(&effective, codecs)?;
        match apply_workflow_schedule_update(conn, &stored_ws, &existing, true).await? {
            AppliedScheduleUpdate::Updated(row) => {
                overrides::store_workflow_override(
                    conn,
                    workflow_name,
                    &merged,
                    request.actor,
                    request.reason,
                    codecs,
                )
                .await?;
                let stored = overrides::get_workflow_override(conn, workflow_name, codecs).await?;
                Ok(WorkflowOverrideUpdate {
                    outcome: ScheduleUpdateOutcome::Updated(row),
                    stored,
                })
            }
            AppliedScheduleUpdate::SkippedLiveClaim => Ok(WorkflowOverrideUpdate {
                outcome: ScheduleUpdateOutcome::ClaimLive,
                stored,
            }),
        }
    }))
    .await
}
