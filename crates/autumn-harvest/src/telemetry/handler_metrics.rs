//! The shared rules of the update, query and unfinished-handler metrics.
//!
//! The Postgres worker and the `SQLite` runtime both call these helpers. So
//! each label rule and each skip rule has one copy.

use crate::context::WorkflowCommand;
use crate::error::HarvestError;
use crate::event::WorkflowEvent;
use crate::executor::WorkflowOutcome;
use crate::replay::HistoryMatcher;
use crate::types::{ExecutionId, UpdateId};

use super::names_control::UNREGISTERED_UPDATE_NAME;
use super::recorder::MetricsRecorder;

/// One update result to record: the update name, `true` for a completion,
/// and the admit time from history.
pub type UpdateResultMetric = (String, bool, Option<jiff::Timestamp>);

/// Collect `(update_name, completed, admit_ts)` for every `RecordUpdateResult`
/// command in `pending_cmds`, resolving the update name from the
/// `UpdateAdmitted` events in `history_events` (issue #684).
///
/// Pure (no DB), unit-tested. `completed` is `true` for an `Ok` result
/// (→ `harvest.update.completed`) and `false` for an `Err` result
/// (→ `harvest.update.failed`). The caller collects the triples **before** its
/// persist transaction, and emits them only after that transaction commits.
/// So a persist failure never over-counts. `RecordUpdateResult` is produced
/// once on live execution (replay short-circuits in `execute_admitted_update`),
/// so each update result is counted exactly once. An update whose name cannot
/// be resolved from history is labeled `"unknown"` rather than dropped, which
/// keeps the label bounded. That should not happen, because admission always
/// precedes the result.
///
/// The `name` label is bounded to the actual handler set (issue #684). The
/// **result** is the discriminator, not the declarative registry. The raw route
/// `POST /workflows/{id}/update/{name}` can admit an unregistered name. That
/// name then fails the workflow's handler lookup with the exact
/// `"update handler '<name>' not found"` error (see
/// [`crate::context::WorkflowContext::execute_admitted_update`]). Only that case
/// is bucketed to the [`UNREGISTERED_UPDATE_NAME`] sentinel. Every real handler
/// keeps its name, whether registered declaratively via `#[update]` **or**
/// imperatively via `ctx.register_update_handler`. Bucketing against
/// `registry.update_handlers` would be wrong here. It is declarative-only and
/// does not capture imperatively-registered handlers (the common pattern). So
/// it would mislabel legitimate updates as unregistered.
#[must_use]
pub fn collect_update_result_metrics(
    history_events: &[WorkflowEvent],
    pending_cmds: &[WorkflowCommand],
) -> Vec<UpdateResultMetric> {
    // Fast path: nothing to resolve or emit.
    if !pending_cmds
        .iter()
        .any(|c| matches!(c, WorkflowCommand::RecordUpdateResult { .. }))
    {
        return Vec::new();
    }

    // Resolve both the update name AND its admit timestamp (issue #781) from the
    // `UpdateAdmitted` events in history. The timestamp is the start point of
    // the admit→terminal latency histogram. A `RecordUpdateResult` whose admit
    // is not in the loaded history yields name "unknown" AND a `None` timestamp
    // together. So its histogram sample is skipped rather than fabricated. That
    // should not happen, because admission always precedes the result.
    let mut admitted: std::collections::HashMap<UpdateId, (&str, jiff::Timestamp)> =
        std::collections::HashMap::new();
    for event in history_events {
        if let WorkflowEvent::UpdateAdmitted {
            update_id,
            name,
            timestamp,
            ..
        } = event
        {
            admitted.insert(*update_id, (name.as_str(), *timestamp));
        }
    }

    pending_cmds
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::RecordUpdateResult { update_id, result } => {
                let resolved = admitted.get(update_id).copied();
                let name = resolved.map_or("unknown", |(name, _)| name);
                let admit_ts = resolved.map(|(_, ts)| ts);
                let label = if is_unregistered_update_failure(name, result) {
                    UNREGISTERED_UPDATE_NAME
                } else {
                    name
                };
                Some((label.to_owned(), result.is_ok(), admit_ts))
            }
            _ => None,
        })
        .collect()
}

/// Admit→terminal latency in seconds for the `harvest.update.duration` histogram
/// (issue #781).
///
/// Pure and unit-tested. `admit_ts` is the recorded `UpdateAdmitted.timestamp`.
/// It is `None` when the admit could not be resolved from history. Then the
/// histogram sample is **skipped**: `None` is returned, so the caller emits
/// nothing. `now` is the terminal time at the post-commit emit. A negative
/// delta (clock skew across event appends) clamps to `0.0`, never a
/// garbage/negative sample.
#[allow(clippy::cast_precision_loss)] // realistic admit→terminal latencies (ms) are far within f64's exact range
#[must_use]
pub fn update_admit_duration_secs(
    admit_ts: Option<jiff::Timestamp>,
    now: jiff::Timestamp,
) -> Option<f64> {
    let admit = admit_ts?;
    let millis = crate::time::num_milliseconds(now - admit).max(0);
    Some(millis as f64 / 1000.0)
}

/// Whether a `RecordUpdateResult` is the "update handler not found" failure a
/// genuinely-unregistered update name produces (issue #684).
///
/// The exact error is `format!("update handler '{name}' not found")`, minted by
/// [`crate::context::WorkflowContext::execute_admitted_update`] when no handler
/// is registered for the admitted name. Matching the exact string (including the
/// name) keeps a real handler that happens to return a similar message from
/// being mislabeled.
#[must_use]
pub fn is_unregistered_update_failure(
    name: &str,
    result: &Result<serde_json::Value, String>,
) -> bool {
    matches!(result, Err(error) if *error == format!("update handler '{name}' not found"))
}

/// Select the command list carrying this cycle's `RecordUpdateResult`s given
/// the workflow outcome (issue #684).
///
/// On a [`WorkflowOutcome::Suspended`] outcome the update results live **inside
/// the outcome's `commands`**. The executor returns
/// `(Suspended { commands }, vec![])`, so the second tuple element
/// (`pending_cmds`) is empty. On every other outcome (terminal-with-commands,
/// continue-as-new) the update results ride in `pending_cmds`. Reading only
/// `pending_cmds` silently undercounts the **common** case. There an admitted
/// update completes and the long-running workflow loops back to a
/// `wait_for_signal` / activity and suspends.
#[must_use]
pub fn update_result_command_source<'a>(
    outcome: &'a WorkflowOutcome,
    pending_cmds: &'a [WorkflowCommand],
) -> &'a [WorkflowCommand] {
    match outcome {
        WorkflowOutcome::Suspended { commands } => commands,
        _ => pending_cmds,
    }
}

/// Emit the result counter and the duration of each collected update result.
///
/// The counter is `harvest.update.completed` or `harvest.update.failed`
/// (issue #684). The histogram is the admit-to-terminal latency
/// `harvest.update.duration` (issue #781). Each result is an
/// `(update_name, completed, admit_ts)` triple.
///
/// Call it only after the commit that persists the results. The
/// `update_name` is already bounded by [`collect_update_result_metrics`], so
/// this helper emits the name verbatim.
///
/// The histogram records `now - admit_ts` in seconds. All results in one
/// call share the terminal time `now`. A result whose admit could not be
/// resolved from history (`admit_ts == None`) records the counter but
/// **skips** the histogram sample — never a fabricated `0`.
pub fn emit_update_result_metrics<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    workflow_name: &str,
    queue: &str,
    results: &[UpdateResultMetric],
    now: jiff::Timestamp,
) {
    for (update_name, completed, admit_ts) in results {
        let outcome = if *completed {
            metrics.record_update_completed(workflow_name, update_name, queue);
            "completed"
        } else {
            metrics.record_update_failed(workflow_name, update_name, queue);
            "failed"
        };
        if let Some(duration_secs) = update_admit_duration_secs(*admit_ts, now) {
            metrics.record_update_duration(
                workflow_name,
                update_name,
                queue,
                outcome,
                duration_secs,
            );
        }
    }
}

/// Emit `harvest.query.duration` for one query handler call (issue #234).
///
/// `duration_secs` is the time of the handler call, not of the replay that
/// rebuilt its state. A query that no handler serves records nothing. Its
/// name comes from the caller, so a label for it would have no bound. Any
/// other result records its status: `true` for `Ok`, `false` for `Err`.
pub fn emit_query_completed<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    query_name: &str,
    duration_secs: f64,
    result: &Result<serde_json::Value, HarvestError>,
) {
    if matches!(result, Err(HarvestError::QueryHandlerNotFound(_))) {
        return;
    }
    metrics.record_query_completed(query_name, duration_secs, result.is_ok());
}

/// Report the admitted updates of a closed run that have no result (issue
/// #536).
///
/// `events` is the full history of the run. A count above zero logs a
/// warning and records `harvest.workflow.unfinished_handlers` with the kind
/// `update`. Returns the count.
pub fn report_unfinished_update_handlers<M: MetricsRecorder + ?Sized>(
    metrics: Option<&M>,
    exec_id: ExecutionId,
    workflow_name: &str,
    events: Vec<WorkflowEvent>,
) -> usize {
    let count = HistoryMatcher::active_update_handlers(&events).len();
    drop(events);
    if count > 0 {
        tracing::warn!(
            workflow_name = workflow_name,
            execution_id = %exec_id,
            unfinished_update_handler_count = count,
            "Workflow completed with unfinished update handlers"
        );
        if let Some(recorder) = metrics {
            recorder.record_workflow_unfinished_handlers(
                workflow_name,
                "update",
                u64::try_from(count).unwrap_or(u64::MAX),
            );
        }
    }
    count
}

#[test]
fn reports_only_updates_still_pending_at_history_end() {
    let admit = |update_id| WorkflowEvent::UpdateAdmitted {
        update_id,
        name: "edit".into(),
        input: serde_json::Value::Null,
        timestamp: Default::default(),
    };
    let completed = UpdateId::new();
    let failed = UpdateId::new();
    let events = vec![
        admit(completed),
        admit(UpdateId::new()),
        admit(failed),
        WorkflowEvent::UpdateCompleted {
            update_id: completed,
            output: serde_json::Value::Null,
        },
        WorkflowEvent::UpdateFailed {
            update_id: failed,
            error: "rejected".into(),
        },
    ];
    let count = report_unfinished_update_handlers::<dyn MetricsRecorder>(
        None,
        ExecutionId::new(),
        "document",
        events,
    );
    assert_eq!(count, 1);
}
