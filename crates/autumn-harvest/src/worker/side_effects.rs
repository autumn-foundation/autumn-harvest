//! Side effects of workflow commands: update results, search attributes, logs and streams.

use crate::context::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::executor::WorkflowOutcome;
use crate::store;
use crate::types::ExecutionId;
use diesel_async::{AsyncConnection, AsyncPgConnection};

/// Builds the `UpdateCompleted` / `UpdateFailed` events that
/// [`persist_update_result_commands`] appends for `commands`.
///
/// A caller that persists update results inline and then keeps running
/// on `history_events` must add these events too. Otherwise a replay of
/// that history sees only `UpdateAdmitted`, and the handler runs again.
pub(super) fn update_result_events(commands: &[WorkflowCommand]) -> Vec<WorkflowEvent> {
    commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::RecordUpdateResult { update_id, result } => Some(match result {
                Ok(output) => WorkflowEvent::UpdateCompleted {
                    update_id: *update_id,
                    output: output.clone(),
                },
                Err(error) => WorkflowEvent::UpdateFailed {
                    update_id: *update_id,
                    error: error.clone(),
                },
            }),
            _ => None,
        })
        .collect()
}

/// Append `UpdateCompleted` or `UpdateFailed` events for each
/// `RecordUpdateResult` command in `commands`, in order.
///
/// Used to durably record in-flight update results before the terminal workflow
/// event (`WorkflowCompleted`, `WorkflowFailed`, or a suspension side-effect).
/// `next_event_id` is advanced by the number of events written. With no such
/// command, it writes nothing.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when `next_event_id` would overflow, and
/// the error of the append when it fails. On an error, `next_event_id` does
/// not change.
pub(super) async fn persist_update_result_commands(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
    next_event_id: &mut i32,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    let events = update_result_events(commands);

    if events.is_empty() {
        return Ok(());
    }

    let advanced_event_id = next_event_id
        .checked_add(i32::try_from(events.len()).unwrap_or(i32::MAX))
        .ok_or_else(|| crate::error::HarvestError::Database("Event ID overflow".to_string()))?;

    store::append_events_with_codecs(conn, exec_id, &events, *next_event_id, codecs).await?;
    *next_event_id = advanced_event_id;
    Ok(())
}

/// Collect `(update_name, completed)` pairs for every `RecordUpdateResult`
/// command in `pending_cmds`, resolving the update name from the
/// `UpdateAdmitted` events in `history_events` (issue #684).
///
/// Pure (no DB), unit-tested. `completed` is `true` for an `Ok` result
/// (→ `harvest.update.completed`) and `false` for an `Err` result
/// (→ `harvest.update.failed`). The pairs are collected **before** the persist
/// transaction (which moves `pending_cmds`) but emitted only in the worker's
/// `Persisted` arm, so a persist failure never over-counts. `RecordUpdateResult`
/// is produced once on live execution (replay short-circuits in
/// `execute_admitted_update`), so each update result is counted exactly once.
/// An update whose name cannot be resolved from history is labeled `"unknown"`
/// rather than dropped, which keeps the label bounded. That should not happen,
/// because admission always precedes the result.
///
/// The `name` label is bounded to the actual handler set (issue #684). The
/// **result** is the discriminator, not the declarative registry. The raw route
/// `POST /workflows/{id}/update/{name}` can admit an unregistered name. That
/// name then fails the workflow's handler lookup with the exact
/// `"update handler '<name>' not found"` error (see
/// [`crate::context::WorkflowContext::execute_admitted_update`]). Only that case
/// is bucketed to the
/// [`UNREGISTERED_UPDATE_NAME`](crate::telemetry::UNREGISTERED_UPDATE_NAME)
/// sentinel. Every real handler keeps its name, whether registered
/// declaratively via `#[update]` **or** imperatively via
/// `ctx.register_update_handler`. Bucketing against `registry.update_handlers`
/// would be wrong here. It is declarative-only and does not capture
/// imperatively-registered handlers (the common pattern). So it would mislabel
/// legitimate updates as unregistered.
pub(super) fn collect_update_result_metrics(
    history_events: &[WorkflowEvent],
    pending_cmds: &[WorkflowCommand],
) -> Vec<(String, bool, Option<jiff::Timestamp>)> {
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
    let mut admitted: std::collections::HashMap<crate::types::UpdateId, (&str, jiff::Timestamp)> =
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
                    crate::telemetry::UNREGISTERED_UPDATE_NAME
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
/// nothing. `now` is the terminal time (`Timestamp::now()` at the post-commit emit).
/// A negative delta (clock skew across event appends) clamps to `0.0`, never a
/// garbage/negative sample.
#[allow(clippy::cast_precision_loss)] // realistic admit→terminal latencies (ms) are far within f64's exact range
pub(super) fn update_admit_duration_secs(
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
pub(super) fn is_unregistered_update_failure(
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
/// `(Suspended { commands }, vec![])`, so the worker's second tuple element
/// (`pending_cmds`) is empty. On every other outcome (terminal-with-commands,
/// continue-as-new) the update results ride in `pending_cmds`. Reading only
/// `pending_cmds` silently undercounts the **common** case. There an admitted
/// update completes and the long-running workflow loops back to a
/// `wait_for_signal` / activity and suspends. The persist path is the same
/// single main transaction in both cases (`handle_suspended_workflow` for
/// suspend, `persist_terminal_outcome_commands` for terminal). So the
/// `Persisted`-arm emission is post-commit and exactly-once for both, once the
/// source is right.
pub(super) fn update_result_command_source<'a>(
    outcome: &'a WorkflowOutcome,
    pending_cmds: &'a [WorkflowCommand],
) -> &'a [WorkflowCommand] {
    match outcome {
        WorkflowOutcome::Suspended { commands } => commands,
        _ => pending_cmds,
    }
}

/// Emit `harvest.update.completed` / `harvest.update.failed` (issue #684) AND the
/// `harvest.update.duration` admit→terminal latency histogram (issue #781) for
/// each collected `(update_name, completed, admit_ts)` triple. Shared by the
/// worker's `Persisted`-arm terminal/suspend emission and the two inline
/// external-signal suspension branches. Those branches persist their update
/// results outside the main transaction, and would otherwise leave them
/// uncounted.
///
/// The `update_name` is already bounded by `collect_update_result_metrics`, so
/// this helper emits the name verbatim. That function buckets the
/// handler-not-found failure of an unregistered name to the
/// [`UNREGISTERED_UPDATE_NAME`](crate::telemetry::UNREGISTERED_UPDATE_NAME)
/// sentinel (issue #684).
///
/// The histogram (issue #781) records `now - admit_ts` in seconds, capturing a
/// single `now` at the top so all results in one cycle share a terminal time.
/// A result whose admit could not be resolved from history (`admit_ts == None`)
/// records the counter but **skips** the histogram sample — never a fabricated
/// `0`. This piggybacks on the completed/failed counters' exact post-commit
/// path, so the histogram shares their delivery semantics.
pub(super) fn emit_update_result_metrics(
    metrics: &dyn crate::telemetry::MetricsRecorder,
    workflow_name: &str,
    queue: &str,
    results: &[(String, bool, Option<jiff::Timestamp>)],
) {
    let now = jiff::Timestamp::now();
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

/// Extract the terminal outcome's `unhandled_signals` map for post-commit
/// emission (issue #684).
///
/// Populated only on [`WorkflowOutcome::Completed`] / [`WorkflowOutcome::Failed`];
/// empty for `Suspended` (not terminal) and `ContinuedAsNew` (carries no map).
/// The caller collects this **before** the persist transaction moves `outcome`,
/// and emits it only in the `Persisted` arm. So `harvest.signal.unhandled`
/// counts durable terminal outcomes exactly once. A `ParkedPaused` discard or
/// a persist failure returns before the emit and never over-counts.
pub(super) fn outcome_unhandled_signals(
    outcome: &WorkflowOutcome,
) -> std::collections::BTreeMap<String, u64> {
    match outcome {
        WorkflowOutcome::Completed {
            unhandled_signals, ..
        }
        | WorkflowOutcome::Failed {
            unhandled_signals, ..
        } => unhandled_signals.clone(),
        _ => std::collections::BTreeMap::new(),
    }
}

/// Emit `harvest.signal.unhandled` once per unconsumed occurrence from a
/// terminal outcome's `unhandled_signals` map (issue #684).
///
/// The map is grouped by signal name for the executor's bookkeeping. But the
/// signal `name` is NOT a metric label (issue #684): the send route is
/// free-form, and no declared registry bounds it. This sums the per-name
/// counts. It emits one increment per unconsumed occurrence against the single
/// `(workflow, queue)` series. So the counter still reflects the terminal
/// outcome's total unconsumed-signal volume, without the unbounded name
/// dimension.
///
/// Called only from the worker's post-commit `Persisted` arm, the same
/// discipline as `harvest.update.completed/failed`. So the counter represents
/// DURABLE terminal outcomes only. This arm is reached only after the persist
/// transaction commits. It is downstream of the #603 ND-block gate
/// (`Failed{nd:Some}` early-returns before persist). It is also downstream of
/// `check_paused_and_park`: a claimed-then-paused race returns via
/// `ParkedPaused`, never here. Cancel/Terminate/Execution-timeout/Parent-close
/// never carry a driven matcher, and so never a populated map. The map is empty
/// for every non-terminal path, which makes this a no-op there.
pub(super) fn emit_unhandled_signal_metrics(
    metrics: &dyn crate::telemetry::MetricsRecorder,
    workflow_name: &str,
    queue: &str,
    by_name: &std::collections::BTreeMap<String, u64>,
) {
    let total: u64 = by_name.values().sum();
    for _ in 0..total {
        metrics.record_signal_unhandled(workflow_name, queue);
    }
}

/// Apply `UpsertSearchAttributes` patches from `commands` to `base` in memory.
///
/// Returns the patched value, or the original `base` if no patch commands exist.
pub(super) fn apply_search_attrs_patch_in_memory(
    base: Option<serde_json::Value>,
    commands: &[WorkflowCommand],
) -> Option<serde_json::Value> {
    // Return before any allocation when no command patches the attributes.
    let has_patches = commands
        .iter()
        .any(|cmd| matches!(cmd, WorkflowCommand::UpsertSearchAttributes { .. }));
    if !has_patches {
        return base;
    }

    // Patch the JSON object in place, with no intermediate map.
    let mut obj = base
        .and_then(|v| {
            if let serde_json::Value::Object(m) = v {
                Some(m)
            } else {
                None
            }
        })
        .unwrap_or_default();

    for cmd in commands {
        if let WorkflowCommand::UpsertSearchAttributes { patch } = cmd {
            for (k, v) in patch {
                match v {
                    Some(val) => {
                        obj.insert(k.clone(), val.clone());
                    }
                    None => {
                        obj.remove(k);
                    }
                }
            }
        }
    }

    if obj.is_empty() {
        None
    } else {
        Some(serde_json::Value::Object(obj))
    }
}

/// In-memory equivalent of [`crate::store::update_search_attrs`]'s merge
/// semantics, for a raw key/value patch (as opposed to
/// [`apply_search_attrs_patch_in_memory`]'s `WorkflowCommand`-sourced
/// patches). `Some(v)` merges `v` in; `None` removes the key.
///
/// Unlike [`apply_search_attrs_patch_in_memory`], an empty result is **not**
/// collapsed to `None`. It stays `Some(Value::Object({}))`, which matches the
/// DB write of `store::update_search_attrs` exactly. That write always stores
/// `Some(new_attrs)` and never clears the column to SQL `NULL`. So a caller
/// that keeps an in-memory `WorkflowExecution` snapshot consistent with a
/// same-transaction `store::update_search_attrs` call sees byte-identical
/// `search_attrs`. Issue #603: this keeps the two callers' snapshots from
/// silently reintroducing cleared ND diagnostic keys. One example is a
/// continue-as-new successor built from the stale pre-clear reference.
///
/// `search_attrs` is an unvalidated `Option<serde_json::Value>` at the model
/// layer, because the start API accepts any JSON value, not only objects. So
/// `base` can legitimately be a scalar or array. When the patch contains ONLY
/// removals, none of its keys can exist inside a scalar/array value. So
/// applying it is a no-op by definition: return `base` UNCHANGED rather than
/// silently discard it into a fresh empty object. Every current caller passes
/// that shape: the six-key diagnostic strip of
/// [`nd_search_attrs_clear_patch`](super::nd_search_attrs_clear_patch).
/// The rerun (#777) and reset-fork (#148/#538) clones and the #603 recovery
/// clear use it. Only a patch with at least one INSERTION coerces a non-object
/// base to a map. New key/value data requires an object shape, and there is no
/// faithful alternative.
pub fn apply_raw_search_attrs_patch_in_memory(
    base: Option<serde_json::Value>,
    patch: &std::collections::HashMap<String, Option<serde_json::Value>>,
) -> Option<serde_json::Value> {
    if patch.is_empty() {
        return base;
    }
    let has_insertion = patch.values().any(Option::is_some);
    if !has_insertion
        && let Some(v) = &base
        && !v.is_object()
    {
        return base;
    }
    let mut merged = match base {
        Some(serde_json::Value::Object(m)) => m,
        _ => serde_json::Map::new(),
    };
    for (key, value) in patch {
        match value {
            Some(v) => {
                merged.insert(key.clone(), v.clone());
            }
            None => {
                merged.remove(key.as_str());
            }
        }
    }
    Some(serde_json::Value::Object(merged))
}

/// Apply `UpsertSearchAttributes` commands from a command list to the DB.
///
/// Multiple `UpsertSearchAttributes` commands are merged left-to-right before
/// the single DB update. So the cycle costs one round-trip, however many
/// `upsert_search_attrs` calls the workflow made. With no patch, it writes
/// nothing. A pinned decision writes under its owner fence.
///
/// # Errors
///
/// Returns an error when the owner fence fails or the update fails.
pub(super) async fn persist_search_attrs_from_commands(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
) -> HarvestResult<()> {
    // Allocate the merged map only when a patch command exists.
    let mut merged: Option<std::collections::HashMap<String, Option<serde_json::Value>>> = None;

    for cmd in commands {
        if let WorkflowCommand::UpsertSearchAttributes { patch } = cmd {
            let m = merged.get_or_insert_with(std::collections::HashMap::new);
            for (k, v) in patch {
                m.insert(k.clone(), v.clone());
            }
        }
    }

    let merged = match merged {
        Some(m) if !m.is_empty() => m,
        _ => return Ok(()),
    };

    // Issue #2251: a pinned decision writes the projection under its owner
    // fence, so a stale owner cannot overwrite a newer value.
    if crate::decision_owner::pinned_decision().is_none() {
        return store::update_search_attrs(conn, exec_id, &merged).await;
    }
    Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
        crate::replication::assert_decision_fence(conn).await?;
        store::update_search_attrs(conn, exec_id, &merged).await
    }))
    .await
}

/// The effective DB write resolved from the last `SetCurrentDetails` command
/// in a cycle, if any (issue #593). A 3-way enum rather than
/// `Option<Option<&str>>` (`clippy::option_option`) -- all three states are
/// meaningfully distinct outcomes, not a nested-optionality artifact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CurrentDetailsUpdate<'a> {
    /// No `SetCurrentDetails` command was present this cycle, or the last
    /// one's value was truncated down to empty without an explicit clear.
    /// Skip the write and preserve whatever is already stored.
    NoOp,
    /// The last command was an author-issued explicit clear -- clear the
    /// column to `NULL`.
    Clear,
    /// The last command sets the column to this value.
    Set(&'a str),
}

/// Determines the last `SetCurrentDetails` command's effective DB write, if
/// any (issue #593). Pure, no-DB decision function factored out of
/// [`persist_current_details_from_commands`] so the last-write-wins /
/// empty-clears contract is directly unit-testable.
///
/// The clear decision is read from the command's `explicit_clear` flag --
/// set by the context from the caller's *pre-truncation* input -- rather than
/// from `value.is_empty()`. A non-empty input can truncate down to an empty
/// string when `current_details_cap` is `0`, or smaller than the input's
/// first UTF-8 character. That is a capacity artifact, not an author-issued
/// clear. So it resolves to `NoOp` and preserves whatever is already stored,
/// instead of erasing an existing breadcrumb (PR #894).
pub(super) fn latest_current_details_update(
    commands: &[WorkflowCommand],
) -> CurrentDetailsUpdate<'_> {
    let Some((value, explicit_clear)) = commands.iter().rev().find_map(|cmd| {
        if let WorkflowCommand::SetCurrentDetails {
            value,
            explicit_clear,
        } = cmd
        {
            Some((value.as_str(), *explicit_clear))
        } else {
            None
        }
    }) else {
        return CurrentDetailsUpdate::NoOp;
    };
    if explicit_clear {
        CurrentDetailsUpdate::Clear
    } else if value.is_empty() {
        CurrentDetailsUpdate::NoOp
    } else {
        CurrentDetailsUpdate::Set(value)
    }
}

/// Persist the last `SetCurrentDetails` command to the execution row (issue #473).
///
/// Scans `commands` for [`WorkflowCommand::SetCurrentDetails`] variants and
/// writes the **last** value (last-write-wins) to
/// `harvest_workflow_executions.current_details` in a single `UPDATE`. An
/// explicit (author-issued) empty-string call clears the column to `NULL`
/// (issue #593). Does nothing when no `SetCurrentDetails` command is present.
/// Also does nothing when an extreme cap truncated the last value down to
/// empty without an explicit clear (see [`latest_current_details_update`]).
/// A pinned decision writes under its owner fence.
///
/// # Errors
///
/// Returns an error when the owner fence fails or the update fails.
pub(super) async fn persist_current_details_from_commands(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
) -> HarvestResult<()> {
    let details = match latest_current_details_update(commands) {
        CurrentDetailsUpdate::NoOp => return Ok(()),
        CurrentDetailsUpdate::Clear => None,
        CurrentDetailsUpdate::Set(details) => Some(details),
    };
    // Issue #2251: under the owner fence, as for the search attributes.
    if crate::decision_owner::pinned_decision().is_none() {
        return store::update_current_details(conn, exec_id, details).await;
    }
    Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
        crate::replication::assert_decision_fence(conn).await?;
        store::update_current_details(conn, exec_id, details).await
    }))
    .await
}

/// Collect this cycle's [`WorkflowCommand::RecordLog`] commands into the
/// store-layer line shape, in emission order (issue #790).
///
/// Pure and total: no DB, no I/O. `seq` is a `u64` in the command (the shared
/// `encode_progress_seq` encoding) and an `i64` in the column. The saturating
/// cast is unreachable for a real execution: `epoch` would have to exceed 2^39.
/// It pins to `i64::MAX - 1` rather than wrapping into the reserved truncation
/// slot. So a pathological value can never masquerade as the marker.
pub(super) fn collect_log_lines(commands: &[WorkflowCommand]) -> Vec<store::WorkflowLogLine> {
    commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::RecordLog {
                seq,
                level,
                message,
            } => Some(store::WorkflowLogLine {
                // Clamp strictly BELOW the reserved truncation slot. `try_from`
                // alone would let a `seq` of exactly `i64::MAX` convert
                // successfully and land ON the sentinel, letting a real line
                // masquerade as the marker. Unreachable for a real execution
                // (it needs 2^63 log calls in one cycle), but the guarantee is
                // "can never be forged", so make it total.
                seq: i64::try_from(*seq)
                    .unwrap_or(i64::MAX)
                    .min(store::WORKFLOW_LOG_TRUNCATION_SEQ - 1),
                level: level.as_str(),
                message: message.clone(),
            }),
            _ => None,
        })
        .collect()
}

/// Persist this cycle's durable workflow log lines (issue #790).
///
/// **Best-effort by design — a log write must never fail a workflow.** Logs are
/// observational; wedging a run because an observability table is missing or
/// erroring would be a self-inflicted outage. Two things make "best-effort"
/// actually hold here:
///
/// 1. The write is wrapped in its own nested `transaction`, which Postgres
///    implements as a SAVEPOINT. Without it, a failed statement would poison
///    the *enclosing* persist transaction. Every later statement would fail
///    with "current transaction is aborted". So swallowing the error would not
///    save the cycle. It would corrupt it. The savepoint rolls back just this
///    write.
/// 2. The error is then logged and dropped.
///
/// A no-op opens no savepoint at all: `lines.is_empty()`, i.e. the sink is
/// disabled or the workflow logged nothing. So the disabled path costs one
/// slice scan and nothing else.
pub(super) async fn persist_workflow_logs_from_commands(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
    max_lines: u32,
) {
    let lines = collect_log_lines(commands);
    if lines.is_empty() {
        return;
    }
    let result = Box::pin(conn.transaction::<(), HarvestError, _>(async |c| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(c).await?;
        store::append_workflow_logs(c, exec_id, &lines, max_lines).await?;
        Ok(())
    }))
    .await;
    if let Err(e) = result {
        tracing::warn!(
            execution_id = %exec_id,
            error = %e,
            lines = lines.len(),
            "harvest: failed to persist durable workflow logs (issue #790); \
             logs are observational and best-effort, so the workflow continues"
        );
    }
}

/// Fire a best-effort `pg_notify` for each [`WorkflowCommand::PublishProgress`]
/// command in this decision cycle (issue #791).
///
/// Progress chunks are an **ephemeral** live-output side channel: they are never
/// recorded to `harvest_events` and never replayed. Fired on the worker's
/// persist connection alongside [`persist_current_details_from_commands`]. So a
/// rolled-back cycle's `NOTIFY` is discarded, because pg delivers only on
/// commit. The retried cycle re-fires live, and a committed chunk is never
/// double-delivered.
///
/// One `pg_notify` per chunk (O(chunks) per cycle) preserves each chunk's
/// distinct `seq` and payload. The context suppresses `publish_progress` during
/// replay, so this only ever sees live-frontier chunks.
///
/// **Best-effort**: a notify failure is logged and swallowed, never failing the
/// workflow — a progress chunk is disposable. The context caps each chunk below
/// the Postgres 8000-byte `NOTIFY` limit, so a size-driven failure cannot occur.
///
/// **Per-cycle ceiling**: each chunk is one `SELECT pg_notify(...)` round-trip
/// in the persist transaction. A pathological publish loop (thousands of
/// chunks in one decision cycle) would fire thousands of serial round-trips.
/// It would also burst into Postgres' shared async NOTIFY queue. Chunks beyond
/// [`PROGRESS_MAX_CHUNKS_PER_CYCLE`] are DROPPED best-effort for that cycle with
/// a single aggregated `tracing::warn!` (not one per dropped chunk).
pub(super) async fn notify_progress_from_commands(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
) {
    let mut fired = 0usize;
    let mut dropped_over_cap = 0usize;
    for cmd in commands {
        if let WorkflowCommand::PublishProgress { seq, chunk } = cmd {
            if fired >= PROGRESS_MAX_CHUNKS_PER_CYCLE {
                dropped_over_cap += 1;
                continue;
            }
            fired += 1;
            if let Err(e) =
                crate::notify::notify_workflow_progress(conn, exec_id.as_uuid(), *seq, chunk).await
            {
                tracing::warn!(
                    workflow_exec_id = %exec_id.as_uuid(),
                    seq = *seq,
                    error = %e,
                    "failed to publish progress chunk (best-effort, dropped)"
                );
            }
        }
    }
    if dropped_over_cap > 0 {
        tracing::warn!(
            workflow_exec_id = %exec_id.as_uuid(),
            dropped = dropped_over_cap,
            cap = PROGRESS_MAX_CHUNKS_PER_CYCLE,
            "progress chunks exceeded per-cycle ceiling; excess dropped (best-effort)"
        );
    }
}

/// Collect this cycle's durable stream chunks, in emission order (issue #1974).
///
/// Pure. The offset is a `u64` call ordinal and the column is an `i64`. The
/// cast clamps below [`store::DURABLE_STREAM_TRUNCATION_OFFSET`], so a real
/// chunk can never take the marker slot.
fn collect_durable_stream_chunks(commands: &[WorkflowCommand]) -> Vec<store::DurableStreamChunk> {
    commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::PublishDurableProgress { offset, chunk } => {
                Some(store::DurableStreamChunk {
                    offset: i64::try_from(*offset)
                        .unwrap_or(i64::MAX)
                        .min(store::DURABLE_STREAM_TRUNCATION_OFFSET - 1),
                    chunk: chunk.clone(),
                })
            }
            _ => None,
        })
        .collect()
}

/// Store this cycle's durable stream chunks and wake their readers
/// (issue #1974).
///
/// **Not best-effort.** The rows go into the persist transaction, and an
/// error fails the cycle the same way as `persist_current_details_from_commands`.
/// A committed cycle therefore holds all of its chunks, so a reader sees no
/// gap. A cycle with no durable chunk runs no statement.
///
/// The wake is one note per cycle. The post-commit sender sends it after the
/// write commits, so a full `NOTIFY` queue cannot fail the write (issue
/// #1796). A reader treats the wake as a hint and reads the table.
///
/// # Errors
///
/// Returns an error when the owner fence, the chunk write or the staging of
/// the wake fails.
pub(super) async fn persist_durable_stream_from_commands(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
) -> HarvestResult<()> {
    let chunks = collect_durable_stream_chunks(commands);
    if chunks.is_empty() {
        return Ok(());
    }
    // One transaction for the rows and the wake. The inline paths call this
    // on a bare connection, and inside a persist transaction it is a
    // savepoint.
    Box::pin(conn.transaction::<(), HarvestError, _>(async |c| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(c).await?;
        store::append_stream_chunks(
            c,
            exec_id,
            &chunks,
            crate::context::DURABLE_STREAM_MAX_CHUNKS,
        )
        .await?;
        crate::notify::notify_durable_stream(c, exec_id.as_uuid()).await
    }))
    .await
}

/// Per-decision-cycle ceiling on the number of `ctx.publish_progress` chunks the
/// worker forwards as `pg_notify` round-trips (issue #791). Each chunk is one
/// serial `SELECT pg_notify(...)` in the persist transaction. This bounds the
/// round-trips of a pathological publish loop, and its burst into the shared
/// Postgres async NOTIFY queue. Excess chunks in a single cycle are dropped
/// best-effort (progress is disposable).
const PROGRESS_MAX_CHUNKS_PER_CYCLE: usize = 10_000;
