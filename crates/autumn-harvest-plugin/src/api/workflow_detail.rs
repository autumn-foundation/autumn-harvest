//! Response bodies of the workflow detail, pending-work and handoff routes.

use crate::shard_fanout::UnavailableShard;
use autumn_harvest::WorkflowEvent;
use autumn_harvest::models::WorkflowExecution;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Serialize)]
pub(super) struct WorkflowDetailsResponse {
    pub(super) parent_id: Option<uuid::Uuid>,
    pub(super) execution: WorkflowExecution,
    pub(super) history: Vec<Value>,
    pub(super) external_handoffs: Vec<ExternalHandoffResponse>,
    /// Output of the most recent prior `COMPLETED` run of the same schedule, if any (issue #488).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) last_completion_result: Option<Value>,
    /// Error from the most recent terminal run if it ended `FAILED` or `TIMED_OUT` (issue #488).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) last_error: Option<String>,
    /// Nominal scheduled fire-time (logical slot) for this run, or `None` for manual starts (issue #508).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) scheduled_time: Option<jiff::Timestamp>,
    /// `true` when the execution has more events than the embedded `history` slice (issue #529).
    pub(super) history_truncated: bool,
    /// URL path of the paginated history endpoint for this execution (issue #529).
    pub(super) history_endpoint: String,
    /// `true` when the execution is currently under an ACTIVE legal hold
    /// (issue #747): derived via `legal_hold_active` against the current time.
    /// The raw `legal_hold_*` columns are also auto-surfaced under `execution`.
    pub(super) legal_hold: bool,
}

#[derive(Debug, Serialize)]
pub struct WorkflowStackResponse {
    pub(crate) exec_id: String,
    pub(crate) workflow_id: String,
    pub(crate) workflow_name: String,
    pub(crate) state: String,
    pub(crate) is_terminal: bool,
    pub(crate) pending_activities: Vec<PendingActivity>,
    pub(crate) pending_external_handoffs: Vec<ExternalHandoffResponse>,
    pub(crate) pending_local_activities: Vec<PendingLocalActivity>,
    pub(crate) pending_timers: Vec<PendingTimer>,
    pub(crate) pending_signals: Vec<PendingSignal>,
    pub(crate) buffered_signals: Vec<BufferedSignal>,
    pub(crate) pending_child_workflows: Vec<PendingChildWorkflow>,
    /// `true` when one or more pending-activity heartbeat checkpoints were
    /// withheld because the cumulative per-response checkpoint budget was
    /// exhausted (#503 review). Affected entries carry
    /// `heartbeat_details_omitted_for_budget: true`.
    pub(crate) checkpoints_truncated_for_budget: bool,
    /// `true` when one or more decoded pending-activity inputs were withheld
    /// because the cumulative per-response input budget was exhausted
    /// (issue #608, mirroring the #503 checkpoint budget). Affected entries
    /// carry `input_omitted_for_budget: true`. Present only when read-path
    /// payload decoding was active for this request — omitted otherwise so
    /// flag-off responses stay byte-identical to pre-#608 builds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) inputs_truncated_for_budget: Option<bool>,
    pub(crate) last_event_id: i64,
}

/// Coarse classification of why a workflow appears stalled (issue #486).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StallReason {
    PendingActivity,
    PendingChild,
    AwaitingSignal,
    SleepingTimer,
    NoPendingWork,
}

/// A workflow execution row augmented with stall-discovery fields (issue #486).
///
/// The `#[serde(flatten)]` keeps every `WorkflowExecution` field at the top
/// level of the JSON object. The optional fields are omitted when `None`. A
/// caller that does not use the stalled filter gets the pre-#486 response.
#[derive(Debug, Clone, Serialize)]
pub struct StalledWorkflowRow {
    #[serde(flatten)]
    pub execution: WorkflowExecution,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_event_at: Option<jiff::Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_event_age_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stall_reason: Option<StallReason>,
    /// The execution's current recorded `harvest_events` count, computed on
    /// read (issue #704, AC2). Only the `history_bloat_min_events` discovery
    /// parameter populates it (`load_history_bloat_workflows`). Every other
    /// list response omits it, never `null`. That includes the older
    /// `min_history_events` filter (issue #493). So the field stays additive
    /// and backward compatible. See `docs/api-contract.json` and PR #1139 for
    /// the distinct contracts of the two parameters.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub history_event_count: Option<i64>,
}

impl From<WorkflowExecution> for StalledWorkflowRow {
    fn from(execution: WorkflowExecution) -> Self {
        Self {
            execution,
            last_event_at: None,
            last_event_age_seconds: None,
            stall_reason: None,
            history_event_count: None,
        }
    }
}

/// The most recent recorded failure for a pending activity (issue #773).
///
/// **Availability differs by activity kind, because retryable failures are not
/// event-sourced (AC2-vs-AC5 reconciliation):**
///
/// - **Regular (task-queue) activities** are the primary #773 target. A
///   backing-off activity has NOT yet emitted an `ActivityFailed` event. Only
///   a *terminal* failure appends one, and that activity leaves the pending
///   list. A *retryable* failure writes its message into the
///   `harvest_task_queue.error` column and re-queues the row as `PENDING`.
///   So `last_failure` for a regular activity comes from that column.
///   `error` carries the message and `attempt` the task-row attempt counter.
///   `error_type` defaults to `"Error"`. `non_retryable` defaults to `false`,
///   because a backing-off task is retryable by definition. `failed_at` and
///   `details` are absent: the task row has no failure timestamp and no
///   structured detail. No migration event-sources these (AC5), so the
///   reduced set is deliberate.
/// - **Local activities** (and any event-sourced failure) DO record a
///   `LocalActivityFailed` event per attempt, so the full typed set is present,
///   including `failed_at` (the event timestamp).
///
/// Surfaced on `PendingActivity` / `PendingLocalActivity` so an operator
/// triaging a backing-off activity sees *why* it is retrying without a second
/// round-trip. Omitted entirely when the activity has never failed (AC3), so a
/// healthy-run stack response stays byte-identical to pre-#773 builds.
#[derive(Debug, Clone, Serialize)]
pub struct LastFailure {
    /// Low-cardinality error-type name. Defaults to `"Error"` for the
    /// task-row-sourced regular-activity path and for local activities (the
    /// `LocalActivityFailed` event carries no typed error-type).
    pub(crate) error_type: String,
    /// Human-readable failure message. Always present.
    pub(crate) error: String,
    /// Attempt number of this (the latest) recorded failure; consistent with
    /// the sibling `next_retry_at` countdown (AC4).
    pub(crate) attempt: i32,
    /// `true` when the worker skipped retry and routed straight to DLQ. Always
    /// `false` for the regular-activity task-row path (a backing-off task is
    /// retryable by definition) and for local activities.
    pub(crate) non_retryable: bool,
    /// When the failure was recorded: the `harvest_events.timestamp` of the
    /// `LocalActivityFailed` event. `None` and omitted for the regular
    /// task-row path, which has no failure timestamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) failed_at: Option<jiff::Timestamp>,
    /// Optional structured failure details (`ActivityFailure::with_details`).
    /// Both sources leave it `None` today: the task row has no structured
    /// detail, and `LocalActivityFailed` carries none. The field stays for
    /// forward compatibility. Omitted when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) details: Option<serde_json::Value>,
}

/// Build a map of `activity_id` → most-recent [`LastFailure`] from a slice of
/// decoded `(event_id, event, timestamp)` triples (issue #773). Only
/// `LocalActivityFailed` events contribute; the entry with the highest
/// `event_id` wins per activity (AC4), independent of iteration order. Pure and
/// DB-free so it is unit-testable without a database.
///
/// This is the **local-activity** failure source only. The join site reads
/// regular (task-queue) failures from the `harvest_task_queue.error` column.
/// A *retryable* regular failure appends no `ActivityFailed` event. So an
/// event-sourced map would miss exactly the backing-off activities that #773
/// targets.
///
/// `LocalActivityFailed` carries only `activity_id`, `error` and `attempt`.
/// So `error_type` defaults to `"Error"`, `non_retryable` to `false`, and
/// `details` to `None`. `failed_at` is the event timestamp.
pub fn latest_failures_by_activity(
    events: &[(i64, WorkflowEvent, jiff::Timestamp)],
) -> std::collections::HashMap<uuid::Uuid, LastFailure> {
    let mut map: std::collections::HashMap<uuid::Uuid, (i64, LastFailure)> =
        std::collections::HashMap::new();
    for (event_id, event, ts) in events {
        let WorkflowEvent::LocalActivityFailed {
            activity_id,
            error,
            attempt,
        } = event
        else {
            continue;
        };
        let activity_uuid = activity_id.as_uuid();
        let failure = LastFailure {
            error_type: "Error".to_string(),
            error: error.clone(),
            attempt: i32::try_from(*attempt).unwrap_or(i32::MAX),
            non_retryable: false,
            failed_at: Some(*ts),
            details: None,
        };
        map.entry(activity_uuid)
            .and_modify(|(existing_id, existing)| {
                if *event_id >= *existing_id {
                    *existing_id = *event_id;
                    *existing = failure.clone();
                }
            })
            .or_insert((*event_id, failure));
    }
    map.into_iter()
        .map(|(k, (_id, failure))| (k, failure))
        .collect()
}

#[derive(Debug, Clone, Serialize)]
pub struct PendingActivity {
    pub(crate) activity_exec_id: String,
    pub(crate) activity_name: String,
    pub(crate) queue: String,
    pub(crate) scheduled_at: jiff::Timestamp,
    pub(crate) attempt: i32,
    pub(crate) max_attempts: i32,
    pub(crate) task_status: String,
    pub(crate) claimed_by_worker_id: Option<String>,
    /// The pending task's input payload, tolerantly decoded (issue #608).
    /// Present **only** when read-path decoding is active for this request:
    /// deployment opt-in plus harvest-admin access. Otherwise omitted, so
    /// flag-off responses stay byte-identical to pre-#608 builds. `None` for
    /// external-handoff rows. Withheld when the decoded payload exceeds the
    /// activity's input cap or the per-response input budget.
    /// `input_truncated` and `input_omitted_for_budget` tell why. The #503
    /// policy for heartbeat checkpoints is the same.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) input: Option<serde_json::Value>,
    /// `true` when the decoded input exceeded this activity's effective
    /// input-payload cap (#252) and was withheld. `input_bytes` gives the
    /// size. Mirrors `heartbeat_details_truncated`. It is an `Option`, unlike
    /// the checkpoint trio, only so flag-off responses omit the key.
    /// Populated whenever decoding is active for the request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) input_truncated: Option<bool>,
    /// `true` when this input was within its own cap, but earlier activities
    /// had used up the per-response input budget (issue #608). Mirrors the
    /// #503 checkpoint budget. `input_bytes` still reports its size. Present
    /// only when decoding is active for the request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) input_omitted_for_budget: Option<bool>,
    /// Observed serialized byte size of the decoded input. Present only when
    /// decoding is active for the request (and the row is a task-queue
    /// activity, not an external handoff).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) input_bytes: Option<u64>,
    pub(crate) last_heartbeat_at: Option<jiff::Timestamp>,
    /// Latest heartbeat checkpoint payload reported by the activity via
    /// `ctx.heartbeat(...)` — the current value of
    /// `harvest_task_queue.heartbeat_details` (issue #503). `null` when no
    /// heartbeat payload has been flushed, or when the stored payload exceeds
    /// the activity-result payload cap (see `heartbeat_details_truncated`).
    /// Read-only: surfacing this never mutates the column or affects
    /// retry-resume semantics.
    pub(crate) heartbeat_details: Option<serde_json::Value>,
    /// `true` when the stored heartbeat payload exceeded this activity's
    /// effective result-payload cap (#252) and was withheld from the response;
    /// inspect `heartbeat_details_bytes` for the size. This reflects the
    /// *individual* payload's own size only — see `heartbeat_details_omitted_for_budget`
    /// for the cross-activity response budget.
    pub(crate) heartbeat_details_truncated: bool,
    /// `true` when this checkpoint was within its own cap, but earlier
    /// activities had used up the per-response checkpoint budget (#503).
    /// `heartbeat_details_bytes` still reports its size.
    pub(crate) heartbeat_details_omitted_for_budget: bool,
    /// Observed byte size of the stored heartbeat payload, when one exists.
    pub(crate) heartbeat_details_bytes: Option<u64>,
    pub(crate) next_retry_at: Option<jiff::Timestamp>,
    pub(crate) schedule_to_start_deadline: Option<jiff::Timestamp>,
    pub(crate) start_to_close_deadline: Option<jiff::Timestamp>,
    pub(crate) heartbeat_deadline: Option<jiff::Timestamp>,
    /// The most recent recorded failure for this activity (issue #773),
    /// derived from the task-row `error` column. Omitted when the
    /// activity has never failed (AC3). `None` for external-handoff rows.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_failure: Option<LastFailure>,
}

/// A `std::io::Write` sink that counts bytes and discards them. Used to measure
/// the serialized size of a heartbeat checkpoint without allocating a full copy
/// of a potentially pathological (multi-MiB) payload (#503 review).
struct ByteCountWriter(u64);

impl std::io::Write for ByteCountWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Compute the cap decision for a stored heartbeat checkpoint payload from a
/// borrow, without cloning. Returns `(truncated, bytes)`: `truncated` is `true`
/// when a payload exists and exceeds `cap`; `bytes` is the observed serialized
/// size whenever a payload exists. A `cap` of `0` means uncapped. Pure (#503).
///
/// The API projection (`project_heartbeat_details`) and the UI cell renderer
/// share this core, so neither clones an over-cap payload only to drop it. A
/// non-allocating counting writer measures the size. So an oversized
/// checkpoint is never copied into a second buffer only to be withheld.
pub fn heartbeat_details_truncation(
    value: Option<&serde_json::Value>,
    cap: u64,
) -> (bool, Option<u64>) {
    value.map_or((false, None), |v| {
        let mut counter = ByteCountWriter(0);
        let bytes = serde_json::to_writer(&mut counter, v).map_or(0, |()| counter.0);
        (cap > 0 && bytes > cap, Some(bytes))
    })
}

/// Bound a stored heartbeat checkpoint by the activity-result payload cap.
///
/// The cap (#252) keeps a pathological payload out of the stack response.
/// Returns `(payload, truncated, bytes)`. `payload` is the value when present
/// and within the cap, else `None`. `truncated` is `true` only when over the
/// cap. `bytes` is the serialized size whenever a payload exists. A `cap` of
/// `0` means uncapped. Pure and non-mutating (issue #503).
///
/// Takes the payload by value, so the API hot path makes **zero clones**.
///
/// Despite the name, this is a generic bounded-payload projection. The stack
/// endpoint also bounds decoded pending-activity *inputs* with it (issue
/// #608, PR #936).
pub fn project_heartbeat_details(
    details: Option<serde_json::Value>,
    cap: u64,
) -> (Option<serde_json::Value>, bool, Option<u64>) {
    let (truncated, bytes) = heartbeat_details_truncation(details.as_ref(), cap);
    let payload = if truncated { None } else { details };
    (payload, truncated, bytes)
}

/// Pure cumulative checkpoint-budget core of the stack API and the Vantage UI.
///
/// Takes each entry's *included-checkpoint* byte size in order (#503).
/// `None` means no payload to budget: absent, or withheld by its own cap.
/// Returns the omit-for-budget decision of each entry under one `budget`.
///
/// The first payload-bearing entry is always kept (decision `false`), even
/// over the budget. So one large checkpoint under a raised per-activity cap
/// stays visible. A `budget` of `0` disables budgeting.
pub fn checkpoint_budget_decisions(sizes: &[Option<u64>], budget: u64) -> Vec<bool> {
    let mut running: u64 = 0;
    sizes
        .iter()
        .copied()
        .map(|size| {
            size.is_some_and(|s| {
                let over = budget > 0 && running > 0 && running.saturating_add(s) > budget;
                if !over {
                    running = running.saturating_add(s);
                }
                over
            })
        })
        .collect()
}

/// Apply [`checkpoint_budget_decisions`] to a stack response so a fan-out
/// workflow with many heartbeating activities cannot return roughly
/// `count × cap` bytes (#503 review). Withheld checkpoints get
/// `heartbeat_details = None` + `heartbeat_details_omitted_for_budget = true`,
/// while their `heartbeat_details_bytes` size is still reported. Returns `true`
/// when at least one checkpoint was withheld for budget.
pub fn apply_checkpoint_response_budget(activities: &mut [PendingActivity], budget: u64) -> bool {
    // Only entries with an included payload participate in the budget; absent or
    // individually-truncated entries (`heartbeat_details == None`) map to `None`.
    let sizes: Vec<Option<u64>> = activities
        .iter()
        .map(|pa| {
            pa.heartbeat_details
                .is_some()
                .then(|| pa.heartbeat_details_bytes.unwrap_or(0))
        })
        .collect();
    let mut any_withheld = false;
    for (pa, omit) in activities
        .iter_mut()
        .zip(checkpoint_budget_decisions(&sizes, budget))
    {
        if omit {
            pa.heartbeat_details = None;
            pa.heartbeat_details_omitted_for_budget = true;
            any_withheld = true;
        }
    }
    any_withheld
}

/// Apply [`checkpoint_budget_decisions`] to the decoded pending-activity
/// inputs of a stack response, mirroring [`apply_checkpoint_response_budget`].
/// A fan-out workflow with many pending activities then cannot return roughly
/// `count × cap` bytes of decoded inputs (issue #608, PR #936 review).
/// Withheld inputs get `input = None` + `input_omitted_for_budget =
/// Some(true)`, while their `input_bytes` size is still reported. Returns
/// `true` when at least one input was withheld for budget. Only call when
/// read-path decoding is active — with decoding off every `input` is `None`
/// and the response field must stay absent.
pub(super) fn apply_input_response_budget(activities: &mut [PendingActivity], budget: u64) -> bool {
    // Only entries with an included input participate in the budget; absent or
    // individually-truncated entries (`input == None`) map to `None`.
    let sizes: Vec<Option<u64>> = activities
        .iter()
        .map(|pa| pa.input.is_some().then(|| pa.input_bytes.unwrap_or(0)))
        .collect();
    let mut any_withheld = false;
    for (pa, omit) in activities
        .iter_mut()
        .zip(checkpoint_budget_decisions(&sizes, budget))
    {
        if omit {
            pa.input = None;
            pa.input_omitted_for_budget = Some(true);
            any_withheld = true;
        }
    }
    any_withheld
}

/// The local activities that a history schedules and does not finish (issue
/// #773).
///
/// Each row is `(event_type, event_data, timestamp)`, in event order. The
/// Postgres and the SQLite stack (issue #2468) both call it, so the two
/// lists cannot drift.
pub fn fold_pending_local_activities(
    rows: impl IntoIterator<Item = (String, serde_json::Value, jiff::Timestamp)>,
    failures_by_activity: &std::collections::HashMap<uuid::Uuid, LastFailure>,
) -> Vec<PendingLocalActivity> {
    rows.into_iter()
        .fold(
            std::collections::BTreeMap::<String, PendingLocalActivity>::new(),
            |mut acc, (event_type, event_data, ts)| {
                // `harvest_events.event_data` stores the full adjacently-tagged
                // envelope `{"type": ..., "data": {...}}`, so the event's own
                // fields live under `.data`, not at the top level (#773).
                let activity_id = event_data
                    .get("data")
                    .and_then(|d| d.get("activity_id"))
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned);
                match (event_type.as_str(), activity_id) {
                    ("LocalActivityScheduled", Some(activity_exec_id)) => {
                        let activity_name = event_data
                            .get("data")
                            .and_then(|d| d.get("name"))
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        // `LocalActivityFailed.activity_id`, the failure map
                        // key, carries the same `activity_id` string. Parse it
                        // to find the latest failure (issue #773). Attach the
                        // RAW failure here and decode after the fold. An entry
                        // that a later terminal event removes is then never
                        // decoded or audited. So the #608 read-path decode
                        // covers only the surfaced local activities (PR #1022).
                        let last_failure = uuid::Uuid::parse_str(&activity_exec_id)
                            .ok()
                            .and_then(|aid| failures_by_activity.get(&aid).cloned());
                        acc.insert(
                            activity_exec_id.clone(),
                            PendingLocalActivity {
                                activity_exec_id,
                                activity_name,
                                scheduled_at: ts,
                                attempt: 1,
                                max_attempts: 1,
                                task_status: "PENDING".to_string(),
                                last_heartbeat_at: None,
                                next_retry_at: None,
                                start_to_close_deadline: None,
                                heartbeat_deadline: None,
                                last_failure,
                            },
                        );
                    }
                    // Both `LocalActivityCompleted` (success) and
                    // `LocalActivityExhausted` (terminal retry-budget failure,
                    // issue #773) close the local activity, so remove the
                    // pending entry for either. A *bare* `LocalActivityFailed`
                    // (mid-retry, no following `LocalActivityExhausted`) falls
                    // through and correctly stays pending. Without this, a
                    // workflow that catches a terminal local-activity failure
                    // and keeps running would report the exhausted activity as
                    // pending forever (PR #1022).
                    (
                        "LocalActivityCompleted" | "LocalActivityExhausted",
                        Some(activity_exec_id),
                    ) => {
                        acc.remove(&activity_exec_id);
                    }
                    _ => {}
                }
                acc
            },
        )
        .into_values()
        .collect()
}

#[derive(Debug, Serialize)]
pub struct PendingLocalActivity {
    pub(crate) activity_exec_id: String,
    pub(crate) activity_name: String,
    pub(crate) scheduled_at: jiff::Timestamp,
    pub(crate) attempt: i32,
    pub(crate) max_attempts: i32,
    pub(crate) task_status: String,
    pub(crate) last_heartbeat_at: Option<jiff::Timestamp>,
    pub(crate) next_retry_at: Option<jiff::Timestamp>,
    pub(crate) start_to_close_deadline: Option<jiff::Timestamp>,
    pub(crate) heartbeat_deadline: Option<jiff::Timestamp>,
    /// The most recent recorded failure for this local activity (issue #773),
    /// derived from the latest `LocalActivityFailed` event. Omitted when the
    /// activity has never failed (AC3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_failure: Option<LastFailure>,
}

#[derive(Debug, Serialize)]
pub struct PendingTimer {
    pub(crate) timer_id: String,
    pub(crate) name: Option<String>,
    pub(crate) fires_at: jiff::Timestamp,
    pub(crate) created_at: Option<jiff::Timestamp>,
}

#[derive(Debug, Serialize)]
pub struct PendingSignal {
    pub(crate) signal_name: String,
    pub(crate) waiters: i64,
    pub(crate) oldest_waiter_since: jiff::Timestamp,
}

#[derive(Debug, Serialize)]
pub struct BufferedSignal {
    pub(crate) signal_name: String,
    pub(crate) buffered: i64,
    pub(crate) oldest_received_at: jiff::Timestamp,
}

#[derive(Debug, Serialize)]
pub struct PendingChildWorkflow {
    pub(crate) child_exec_id: String,
    pub(crate) child_workflow_name: String,
    pub(crate) state: String,
}

#[derive(Debug, Serialize)]
pub(super) struct ExternalHandoffListResponse {
    pub(super) status: String,
    pub(super) items: Vec<ExternalHandoffResponse>,
    pub(super) shard_coverage: ExternalHandoffShardCoverage,
}

#[derive(Debug, Serialize)]
pub(super) struct ExternalHandoffDetailResponse {
    pub(super) status: String,
    pub(super) item: ExternalHandoffResponse,
    pub(super) shard_coverage: ExternalHandoffShardCoverage,
}

#[derive(Debug, Serialize, Clone)]
pub(super) struct ExternalHandoffShardCoverage {
    #[serde(rename = "inspected_shards")]
    pub(super) inspected: Vec<i32>,
    #[serde(rename = "matched_shards")]
    pub(super) matched: Vec<i32>,
    #[serde(rename = "unavailable_shards")]
    pub(super) unavailable: Vec<UnavailableShard>,
}

// `UnavailableShard` is the shared cross-shard fan-out type from
// `crate::shard_fanout` (imported at the top of this module). It was previously
// duplicated here; issue #756 unified the two structurally-identical
// definitions so the partial-availability shape is single-sourced.

#[derive(Debug, Serialize)]
pub struct ExternalHandoffResponse {
    pub(super) token: String,
    pub(super) workflow: ExternalHandoffWorkflow,
    pub(super) activity: ExternalHandoffActivity,
    pub(super) state: String,
    pub(super) created_at: jiff::Timestamp,
    pub(super) updated_at: jiff::Timestamp,
    pub(super) deadline_at: jiff::Timestamp,
    pub(super) complete_path: String,
    pub(super) fail_path: String,
    pub(super) heartbeat_path: String,
    pub(super) payloads: RedactedPayloadSummary,
}

#[derive(Debug, Serialize)]
pub(super) struct ExternalHandoffWorkflow {
    pub(super) execution_id: String,
    pub(super) workflow_id: String,
    pub(super) workflow_name: String,
    pub(super) shard_id: i32,
}

#[derive(Debug, Serialize)]
pub(super) struct ExternalHandoffActivity {
    pub(super) activity_id: String,
    pub(super) activity_name: String,
}

#[derive(Debug, Serialize)]
pub(super) struct RedactedPayloadSummary {
    pub(super) redacted: bool,
    pub(super) summary: &'static str,
}

pub fn is_terminal_state(state: &str) -> bool {
    matches!(
        state,
        "COMPLETED" | "FAILED" | "CANCELLED" | "TIMED_OUT" | "CONTINUED_AS_NEW" | "TERMINATED"
    )
}

#[cfg(test)]
mod stack_state_tests {
    use super::is_terminal_state;

    #[test]
    fn terminal_state_classifier_includes_timeout_and_continue_as_new() {
        assert!(is_terminal_state("COMPLETED"));
        assert!(is_terminal_state("FAILED"));
        assert!(is_terminal_state("CANCELLED"));
        assert!(is_terminal_state("TIMED_OUT"));
        assert!(is_terminal_state("CONTINUED_AS_NEW"));
        assert!(is_terminal_state("TERMINATED"));
        assert!(!is_terminal_state("RUNNING"));
    }
}
