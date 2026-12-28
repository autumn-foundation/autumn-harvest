//! Replacement of a prior run by a fresh start.

use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

use super::admission::PendingSupersede;
use super::admission::enforce_quota_admission;
use super::params::StartCancelledRun;
use super::params::StartWorkflowParams;
use super::params::StartedWorkflowExecution;
use super::update_with_start::resolve_carryover;
use crate::completion_trigger::DeferredTriggerStart;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::event::WorkflowEvent;
use crate::models::NewWorkflowExecution;
use crate::models::WorkflowExecution;
use crate::queue;
use crate::queue::EnqueueParams;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::types::ExecutionId;

/// Run the latest-wins supersede pass for an admission that created a fresh run
/// (issue #811).
///
/// Called from EVERY fresh-admission path inside the start transaction. These
/// are the plain `ON CONFLICT DO NOTHING` insert and all three
/// `replace_execution` arms. The arms are `ActiveConflictBehavior::Terminate`,
/// `AllowDuplicateFailedOnly` over a FAILED/CANCELLED prior, and
/// `TerminateIfRunning` over a terminal prior.
///
/// A replacement is a fresh admission too (issue #811). It seals THIS
/// `workflow_id`'s own prior. That says nothing about a *different*
/// `workflow_id` holding the same concurrency key. Skipping the pass there let a
/// `limit = 1` group retain both runs despite `cancel_running`.
///
/// A no-op (returns two empty vecs, issues zero statements) unless the request
/// declares `CancelRunning` AND resolved a concurrency key, so `Defer` starts are
/// byte-for-byte unchanged.
///
/// The caller's quota check (`enforce_quota_admission`) runs BEFORE this,
/// exactly as before issue #1228. It now gets a dry-run credit for however
/// many runs this pass is about to shed. The credit is scoped to the
/// checked quota key. It also covers their history bytes. See
/// [`crate::concurrency::dry_run_supersede_credit`]. That credit is what
/// makes a tight quota cap see the freed slot; the actual cancellation
/// stays here, unmoved.
///
/// `credited_ids` (issue #1228 review) is that same call's returned
/// credit: the exact executions it counted as shed. This pass can leave
/// one of them running instead. A candidate's own corrupted
/// `parent_close_policy`, or an unexpected `Config` error from its
/// terminal chokepoint, can make `supersede_inner` skip it. Or the
/// candidate can simply have changed state on its own. That can happen
/// between the dry run's deliberately unlocked scan and this pass's own,
/// later, independent re-scan. See `supersede_inner`'s own doc comment,
/// and [`crate::concurrency::dry_run_supersede_credit`]'s.
///
/// Either way, `enforce_quota_admission` already admitted on the
/// assumption that candidate would be gone. Fresh evidence (issue #1228
/// review): this function still runs INSIDE the same open transaction
/// that admission started. The row insert, the quota check, the
/// `WorkflowStarted` event, and the enqueued task have not committed
/// yet. So a real gap here is not a fait accompli.
///
/// When `credited_ids` and `outcome.superseded` disagree, this function
/// re-validates the SAME quota check against current usage. It uses the
/// real pass's actual outcome instead of the dry run's credit. `quota_
/// policy` and `quota_key` are `enforce_quota_admission`'s own inputs.
/// Every caller below passes them straight through. `None` for either
/// one means no policy, no cap, and so nothing to re-validate. The
/// recheck is then skipped entirely -- the same zero-overhead default
/// that call already keeps. A still-violating recheck returns
/// `QuotaExceeded`. That rolls the whole transaction back through the
/// same path an ordinary rejection already uses.
///
/// `emit_quota_supersede_credit_not_shed` still records the gap either
/// way. The rare cancellation-skip case, a corrupted
/// `parent_close_policy`, is worth alerting on. That holds even when
/// this recheck finds enough OTHER capacity freed to let the admission
/// stand.
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_latest_wins_supersede(
    conn: &mut AsyncPgConnection,
    request: &StartWorkflowParams<'_>,
    exec_id: ExecutionId,
    tx_deferred_checks: &mut Vec<crate::execution::DeferredCheck>,
    // Issue #1197, item 2: passed on to `supersede_running_for_key`, so a
    // nested-admission residual can be counted, not just logged. A residual
    // is a key left transiently over its limit because the only over-limit
    // runs were protected in-flight admissions.
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    credited_ids: &[uuid::Uuid],
    quota_policy: Option<crate::quota::QuotaPolicy>,
    quota_key: Option<&str>,
) -> HarvestResult<(Vec<StartCancelledRun>, Vec<DeferredTriggerStart>)> {
    if !request.concurrency_on_conflict.is_cancel_running() {
        return Ok((Vec::new(), Vec::new()));
    }
    let Some(key) = request.concurrency_key.as_deref() else {
        return Ok((Vec::new(), Vec::new()));
    };

    // Every caller of this function already ran `enforce_quota_admission`
    // earlier in this same transaction. That call acquires `lock_quota_key`
    // under exactly this condition -- see its own early returns.
    // `supersede_running_for_key` needs to know whether that lock is
    // actually held. Waiting on a candidate's row lock could otherwise
    // complete an ABBA cycle against it (issue #1228 review, P1 on the
    // probe's own prior-round fix).
    let quota_lock_held = quota_policy.is_some_and(|p| p.has_any_cap()) && quota_key.is_some();
    let outcome = crate::concurrency::supersede_running_for_key(
        conn,
        request.workflow_name,
        key,
        request.concurrency_limit.unwrap_or(1),
        exec_id,
        metrics,
        quota_lock_held,
    )
    .await?;

    // Issue #1228 review: a credited id this pass did not actually shed
    // (see this function's own doc comment). Always recorded. Only
    // rejected below when the recheck finds the key still over cap.
    let shed_ids: Vec<uuid::Uuid> = outcome
        .superseded
        .iter()
        .map(|run| run.exec_id.as_uuid())
        .collect();
    let not_shed = crate::concurrency::credited_but_not_shed_count(credited_ids, &shed_ids);
    if let (Some(m), Ok(gap @ 1..)) = (metrics, u64::try_from(not_shed)) {
        crate::telemetry::emit_quota_supersede_credit_not_shed(m, request.workflow_name, gap);
    }
    if not_shed > 0 {
        // `pending_supersede: None` -- the real pass already ran above, so
        // there is nothing left to dry-run. This reloads usage and checks
        // it against `quota_policy`, exactly as the caller's own earlier
        // `enforce_quota_admission` call did. It uses the real, final
        // population instead of a credited guess.
        enforce_quota_admission(
            conn,
            quota_policy,
            quota_key,
            request.workflow_name,
            metrics,
            None,
            exec_id,
        )
        .await?;
    }

    let cancel_metrics = outcome
        .superseded
        .iter()
        .map(|run| StartCancelledRun {
            workflow_name: run.workflow_name.clone(),
            queue_name: run.queue_name.clone(),
            superseded: true,
        })
        .collect();
    tx_deferred_checks.extend(outcome.deferred_checks);
    Ok((cancel_metrics, outcome.deferred_starts))
}

/// Seal a finished prior `CONTINUED_AS_NEW` so a start can replace it.
///
/// The caller holds the row lock. The state is read again here because an
/// active prior is cancelled in the same transaction, after the caller read
/// it. Only a finished run can be sealed, and the write is a compare-and-set
/// on the state that was read.
///
/// The seal appends no event. The run's own terminal event stays last in its
/// history, so [`replaced_run_outcome`] can still name its real outcome.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the row is not in a finished state,
/// or when the compare-and-set updates no row.
async fn seal_replaced_execution(
    conn: &mut AsyncPgConnection,
    existing_id: uuid::Uuid,
) -> HarvestResult<()> {
    let current: String = harvest_workflow_executions::table
        .find(existing_id)
        .select(harvest_workflow_executions::state)
        .for_update()
        .first(conn)
        .await
        .map_err(database_error)?;
    if !REPLACEABLE_PRIOR_STATES.contains(&current.as_str()) {
        return Err(HarvestError::Config(format!(
            "workflow execution {} is {current}; a start can only replace a \
             COMPLETED, FAILED, CANCELLED or TIMED_OUT run",
            ExecutionId::from_uuid(existing_id)
        )));
    }
    let updated = diesel::update(
        harvest_workflow_executions::table
            .find(existing_id)
            .filter(harvest_workflow_executions::state.eq(&current)),
    )
    .set((
        harvest_workflow_executions::state.eq("CONTINUED_AS_NEW"),
        harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
    ))
    .execute(conn)
    .await
    .map_err(database_error)?;
    if updated == 0 {
        return Err(HarvestError::Config(format!(
            "workflow execution {} changed state while a start replaced it",
            ExecutionId::from_uuid(existing_id)
        )));
    }
    Ok(())
}

/// The finished states a start-replace may seal over.
const REPLACEABLE_PRIOR_STATES: &[&str] = &["COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"];

/// The outcome a `CONTINUED_AS_NEW` row's own history records.
///
/// A real continue-as-new ends its history with `WorkflowContinuedAsNew`.
/// A start-replace or a shard-staging vacate seals a finished run
/// `CONTINUED_AS_NEW` with no event. Its last lifecycle event is then the
/// outcome it really had. Returns `None` for a real continue-as-new, or when
/// the history names no outcome.
///
/// A workflow task timeout records `WorkflowFailed` for a `TIMED_OUT` run.
/// Its [`crate::failure::ERROR_TYPE_WORKFLOW_TASK_TIMED_OUT`] type makes such
/// a run read back as `TIMED_OUT`. A history written before that type existed
/// reads back as `FAILED`.
#[must_use]
pub fn replaced_run_outcome(events: &[WorkflowEvent]) -> Option<&'static str> {
    events.iter().rev().find_map(|event| match event {
        WorkflowEvent::WorkflowContinuedAsNew { .. }
        | WorkflowEvent::WorkflowResetTerminated { .. } => Some(None),
        WorkflowEvent::WorkflowCompleted { .. } => Some(Some("COMPLETED")),
        WorkflowEvent::WorkflowFailed { error_type, .. }
            if error_type.as_deref()
                == Some(crate::failure::ERROR_TYPE_WORKFLOW_TASK_TIMED_OUT) =>
        {
            Some(Some("TIMED_OUT"))
        }
        WorkflowEvent::WorkflowFailed { .. } => Some(Some("FAILED")),
        WorkflowEvent::WorkflowCancelled { .. } => Some(Some("CANCELLED")),
        WorkflowEvent::WorkflowExecutionTimedOut { .. } => Some(Some("TIMED_OUT")),
        _ => None,
    })?
}

/// The state a result reader reports for a row in `state`.
///
/// A `CONTINUED_AS_NEW` row reports its [`replaced_run_outcome`] when it has
/// one. Every other state reports itself. A value the schema does not allow
/// reports `UNKNOWN`, which the caller treats as not yet terminal.
pub(super) async fn reported_outcome_state(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    state: &str,
) -> HarvestResult<&'static str> {
    if state == "CONTINUED_AS_NEW"
        && let Some(outcome) = replaced_run_outcome_state(conn, exec_id).await?
    {
        return Ok(outcome);
    }
    Ok(crate::lifecycle::WorkflowState::from_db(state).map_or("UNKNOWN", |s| s.as_str()))
}

/// Load `exec_id`'s history and apply [`replaced_run_outcome`] to it.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the history cannot be read.
pub async fn replaced_run_outcome_state(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<&'static str>> {
    let history = store::load_history_undecoded(conn, exec_id).await?;
    Ok(replaced_run_outcome(&history.events))
}

/// Seal `existing` as `CONTINUED_AS_NEW` and insert `new_row` as a fresh run.
///
/// The seal releases the partial unique index slot. The new row gets its own
/// `WorkflowStarted` event and task queue entry.
#[allow(clippy::too_many_arguments)]
pub(super) async fn replace_execution(
    conn: &mut AsyncPgConnection,
    existing: WorkflowExecution,
    new_row: &NewWorkflowExecution<'_>,
    enqueue: &EnqueueParams,
    new_exec_id: ExecutionId,
    request: &StartWorkflowParams<'_>,
    now: jiff::Timestamp,
    quota_policy: Option<crate::quota::QuotaPolicy>,
    quota_key: Option<&str>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    // Issue #1243: `WorkflowStarted.input`/`last_completion_result` are
    // payload-bearing, so this write encodes under the configured registry.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(
    StartedWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<uuid::Uuid>,
)> {
    if request.start_at.is_some_and(|sa| sa < now) {
        return Err(HarvestError::Config(
            "Requested start_at is in the past".to_string(),
        ));
    }

    // Seal the prior execution row as CONTINUED_AS_NEW. That removes it from
    // the partial unique index scope (WHERE state NOT IN sealed states). The
    // new row then inserts without violating the constraint.
    //
    // A MIGRATED seal is the one exception (issue #1317). Only
    // `TerminateIfRunning` can reach this function with `existing.state ==
    // "MIGRATED"`, and only once its live copy is observed terminal (the
    // caller's `seal_observed_terminal` gate). Overwriting `state` here
    // would defeat retention's and erasure's protection of the forwarding
    // pointer, both keyed on `state = 'MIGRATED'` exactly. The active
    // partial index already excludes an observed-terminal seal via
    // `migrated_run_terminal_at IS NULL`. So this row is already outside
    // the uniqueness scope without touching its state at all.
    //
    // Nothing continued this run, so readers must still report its real
    // outcome. See `replaced_run_outcome`.
    if existing.state != "MIGRATED" {
        seal_replaced_execution(conn, existing.id).await?;
    }

    let new_execution = diesel::insert_into(harvest_workflow_executions::table)
        .values(new_row)
        .returning(WorkflowExecution::as_returning())
        .get_result(conn)
        .await
        .map_err(database_error)?;

    if request.max_workflow_input_bytes > 0 {
        let observed = serde_json::to_string(&request.input).map_or(0, |s| s.len() as u64);
        if observed > request.max_workflow_input_bytes {
            return Err(crate::error::HarvestError::PayloadTooLarge {
                kind: crate::error::PayloadKind::WorkflowInput,
                observed_bytes: observed,
                cap_bytes: request.max_workflow_input_bytes,
                workflow_type: request.workflow_name.to_string(),
                activity_name: None,
            });
        }
    }
    // Enforce the declared per-tenant resource quota (issue #946) on this
    // replacement admission too. `replace_execution` is a SECOND
    // row-creation path, reached by `AllowDuplicateFailedOnly`,
    // `TerminateIfRunning`, and a conflict-driven `Terminate`. Without this,
    // a caller could loop one of those reuse policies against a stable
    // `workflow_id`. That would accumulate unbounded active
    // executions/history/DLQ rows for a key well past its declared cap.
    // `existing` is already sealed above (CONTINUED_AS_NEW) when this runs.
    // So it contributes zero to `active_executions`. No double-adjustment is
    // needed beyond what `enforce_quota_admission` already does for the
    // just-inserted row.
    //
    // A `cancel_running` replacement can ALSO need the dry-run credit
    // (issue #1228). A DIFFERENT `workflow_id` can already
    // occupy the same concurrency key. Every caller of this function runs
    // `run_latest_wins_supersede` right after it returns, which would shed
    // that incumbent. Built the same way as the fresh-insert path's, using
    // this replacement's own new row as `self_exec_id`.
    let pending_supersede = if request.concurrency_on_conflict.is_cancel_running()
        && let Some(concurrency_key) = request.concurrency_key.as_deref()
        && quota_policy.is_some_and(|p| p.has_any_cap())
        && quota_key.is_some()
    {
        Some(PendingSupersede {
            concurrency_key,
            concurrency_limit: request.concurrency_limit.unwrap_or(1),
            self_exec_id: new_exec_id,
        })
    } else {
        None
    };
    let credited_ids = enforce_quota_admission(
        conn,
        quota_policy,
        quota_key,
        request.workflow_name,
        metrics,
        pending_supersede,
        new_exec_id,
    )
    .await?;
    let start_timestamp = if request
        .delay
        .is_some_and(|d| d > jiff::SignedDuration::ZERO)
        || request.start_at.is_some()
    {
        enqueue.scheduled_at
    } else {
        Timestamp::now()
    };
    // Resolve scheduled carryover on the replacement path too (issue #488). A reuse
    // policy that replaces a prior row still carries schedule_id/scheduled_for, e.g.
    // AllowDuplicateFailedOnly retrying a failed scheduled slot, or TerminateIfRunning.
    // So the rerun (and any continue-as-new fork from it) must see the previous fire's
    // carryover. It must not behave like a first scheduled run.
    let (carryover_result, carryover_error) = if let Some(sched_id) = request.schedule_id {
        resolve_carryover(
            conn,
            sched_id,
            new_exec_id.as_uuid(),
            request.scheduled_for,
            codecs,
        )
        .await?
    } else {
        (None, None)
    };
    let started_event = WorkflowEvent::WorkflowStarted {
        input: request.input.to_value(),
        timestamp: start_timestamp,
        last_completion_result: carryover_result,
        last_error: carryover_error,
        scheduled_time: request.scheduled_for,
    };
    store::append_events_with_codecs(conn, new_exec_id, &[started_event], 0, codecs).await?;
    queue::enqueue(conn, enqueue).await?;

    Ok((
        StartedWorkflowExecution::from_row(new_execution, true),
        Vec::new(),
        credited_ids,
    ))
}

#[cfg(test)]
mod replaced_run_outcome_tests {
    use super::replaced_run_outcome;
    use crate::event::WorkflowEvent;

    fn continued_as_new() -> WorkflowEvent {
        serde_json::from_value(serde_json::json!({
            "type": "WorkflowContinuedAsNew",
            "data": {
                "new_exec_id": "00000000-0000-0000-0000-000000000001",
                "input": null
            }
        }))
        .expect("a WorkflowContinuedAsNew event")
    }

    fn completed() -> WorkflowEvent {
        WorkflowEvent::WorkflowCompleted {
            output: serde_json::json!(7),
        }
    }

    #[test]
    fn a_real_continue_as_new_has_no_replaced_outcome() {
        assert_eq!(
            replaced_run_outcome(&[completed(), continued_as_new()]),
            None
        );
    }

    #[test]
    fn a_replaced_run_reports_its_last_lifecycle_event() {
        assert_eq!(replaced_run_outcome(&[completed()]), Some("COMPLETED"));
        assert_eq!(
            replaced_run_outcome(&[WorkflowEvent::workflow_failed("boom")]),
            Some("FAILED")
        );
        assert_eq!(
            replaced_run_outcome(&[WorkflowEvent::WorkflowCancelled {
                reason: "stop".into()
            }]),
            Some("CANCELLED")
        );
    }

    #[test]
    fn a_workflow_task_timeout_reads_back_as_timed_out() {
        let timed_out = WorkflowEvent::WorkflowFailed {
            error: "timeout: StartToClose for wf".into(),
            error_type: Some(crate::failure::ERROR_TYPE_WORKFLOW_TASK_TIMED_OUT.into()),
            details: None,
            non_retryable: None,
        };
        assert_eq!(replaced_run_outcome(&[timed_out]), Some("TIMED_OUT"));
    }

    #[test]
    fn a_workflow_that_fails_with_timeout_text_still_reads_as_failed() {
        // An activity timeout that the workflow returns writes the same text.
        assert_eq!(
            replaced_run_outcome(&[WorkflowEvent::workflow_failed(
                "timeout: StartToClose for send_email"
            )]),
            Some("FAILED")
        );
    }

    #[test]
    fn the_last_lifecycle_event_wins() {
        // A redriven run failed once, then completed.
        assert_eq!(
            replaced_run_outcome(&[WorkflowEvent::workflow_failed("boom"), completed()]),
            Some("COMPLETED")
        );
    }

    #[test]
    fn a_history_without_an_outcome_names_none() {
        assert_eq!(replaced_run_outcome(&[]), None);
    }
}
