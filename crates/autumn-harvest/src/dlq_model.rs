//! The pure dead-letter model, shared by both backends.
//!
//! The filters, the results, the typed reasons, the cause classifiers and
//! the aggregation helpers hold no database state. So they build without
//! the `db` feature, and the `SQLite` backend uses the same types. The
//! Postgres store in [`crate::dlq`] re-exports each item.

use std::collections::HashMap;

use jiff::Timestamp;
use uuid::Uuid;

/// Convenience struct for building a new dead-letter entry.
///
/// It owns its strings, so a backend builds it from runtime data. Both
/// backends write it: the Postgres `dlq::dead_letter_with_codecs` and the
/// `SQLite` `SqliteRuntime::dead_letter`.
///
/// `input` is the input as the source row stores it (issue #2043). That is
/// the column form for a workflow task, an activity task and a callback
/// delivery. The writer decodes it once and then encodes it, so the dead
/// letter keeps one envelope layer.
///
/// ## Examples
///
/// ```rust
/// use uuid::Uuid;
/// use autumn_harvest::dlq_model::NewDeadLetterEntry;
///
/// let entry = NewDeadLetterEntry {
///     original_task_id: Uuid::new_v4(),
///     queue_name: "default".to_string(),
///     task_type: "ACTIVITY".to_string(),
///     workflow_exec_id: Some(Uuid::new_v4()),
///     activity_name: Some("send_email".to_string()),
///     input: serde_json::json!({"to": "user@example.com"}),
///     error: "connection refused".to_string(),
///     attempts: 3,
///     owner: None,
///     severity: None,
/// };
/// ```
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct NewDeadLetterEntry {
    pub original_task_id: Uuid,
    pub queue_name: String,
    pub task_type: String,
    pub workflow_exec_id: Option<Uuid>,
    pub activity_name: Option<String>,
    pub input: serde_json::Value,
    pub error: String,
    pub attempts: i32,
    pub owner: Option<String>,
    pub severity: Option<String>,
}

/// The input as a dead-letter row stores it (issue #1979, issue #2043).
///
/// Every caller passes the input as its source row stores it. That is the
/// column form, for a workflow task, an activity task and a callback
/// delivery. So the input is decoded once before it is encoded, which keeps
/// the row to one envelope layer. An input this registry cannot decode is
/// already ciphertext, so it is kept as it is. A quarantine must not fail on
/// a missing key. Both backends store a dead letter with this rule.
///
/// # Errors
///
/// Returns the codec error when the plaintext cannot be encoded.
pub fn dead_letter_input(
    codecs: &crate::payload_codec::PayloadCodecs,
    input: &serde_json::Value,
) -> crate::error::HarvestResult<serde_json::Value> {
    codecs
        .decode_column(input)
        .map_or_else(|_| Ok(input.clone()), |plain| codecs.encode_column(&plain))
}

/// The input of a replayed dead letter, opened for its new task row.
///
/// The flag is `true` when `stored` decodes. Then the value is the
/// plaintext, and the enqueue encodes it again under the column switch. When
/// it does not decode, for example in a process with no key, the value is
/// the stored bytes. The new row then keeps them as they are. Both backends
/// requeue with this rule.
#[must_use]
pub fn open_dead_letter_input(
    codecs: &crate::payload_codec::PayloadCodecs,
    stored: serde_json::Value,
) -> (serde_json::Value, bool) {
    codecs
        .decode_column(&stored)
        .map_or((stored, false), |input| (input, true))
}

/// The activity that a replayed activity dead letter runs again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayedActivity {
    /// The one scheduled activity of the name with no terminal event.
    Pending(crate::types::ActivityExecId),
    /// No scheduled activity of the name waits. The replayed task has no
    /// work, and the Postgres worker drops it at its claim.
    Settled,
    /// More than one scheduled activity of the name waits. The Postgres
    /// worker refuses such a task as non-deterministic.
    Ambiguous,
}

/// The scheduled activities of `history` with no terminal event, with their
/// names, in schedule order.
fn pending_activities(
    history: &[crate::event::WorkflowEvent],
) -> Vec<(crate::types::ActivityExecId, &str)> {
    use crate::event::WorkflowEvent;
    let settled: std::collections::HashSet<_> = history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityCompleted { activity_id, .. }
            | WorkflowEvent::ActivityFailed { activity_id, .. }
            | WorkflowEvent::ActivityTimedOut { activity_id, .. }
            | WorkflowEvent::ActivityCompletedExternally { activity_id, .. }
            | WorkflowEvent::ActivityFailedExternally { activity_id, .. } => Some(*activity_id),
            _ => None,
        })
        .collect();
    history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityScheduled {
                activity_id, name, ..
            } if !settled.contains(activity_id) => Some((*activity_id, name.as_str())),
            _ => None,
        })
        .collect()
}

/// The one activity of `pending` with the name `activity_name`.
fn one_pending(
    pending: &[(crate::types::ActivityExecId, &str)],
    activity_name: &str,
) -> ReplayedActivity {
    let mut named = pending.iter().filter(|(_, name)| *name == activity_name);
    match (named.next(), named.next()) {
        (Some((id, _)), None) => ReplayedActivity::Pending(*id),
        (None, _) => ReplayedActivity::Settled,
        (Some(_), Some(_)) => ReplayedActivity::Ambiguous,
    }
}

/// The activity of `history` that a replayed task of `activity_name` runs.
///
/// A dead letter names its activity, not its activity id. So a replayed
/// task matches the one pending `ActivityScheduled` of the name. The
/// Postgres worker matches a task row with no activity id in this way at
/// its claim.
#[must_use]
pub fn replayed_activity(
    history: &[crate::event::WorkflowEvent],
    activity_name: &str,
) -> ReplayedActivity {
    one_pending(&pending_activities(history), activity_name)
}

/// One activity task row that the seal of a failed run closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClosedActivityTask {
    /// The id of the task row.
    pub task_id: Uuid,
    /// The activity of the row. An earlier Postgres redrive wrote a row
    /// with no activity id.
    pub activity_id: Option<crate::types::ActivityExecId>,
    /// The name of the activity.
    pub activity_name: String,
}

/// The activity tasks of a run that a redrive brings back (issue #3095).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedrivePlan {
    /// The activity id that the row of the dead letter records, if any.
    pub recorded: Option<crate::types::ActivityExecId>,
    /// The activity of the redriven dead letter. A recorded id wins over the
    /// name, so the letter never runs another activity of the same name.
    pub activity: ReplayedActivity,
    /// The closed rows of the other pending activities.
    pub siblings: Vec<Uuid>,
}

/// Whether the last failure of `history` is the quarantine that wrote the
/// activity dead letter with `letter_error` (issue #3095).
///
/// A quarantine writes one error text to the dead letter and to
/// `WorkflowFailed`, and the activity stays pending. An activity that used up
/// its attempts settled, so the workflow code itself ended that run.
#[must_use]
pub fn is_activity_quarantine(
    history: &[crate::event::WorkflowEvent],
    plan: &RedrivePlan,
    letter_error: &str,
) -> bool {
    plan.activity != ReplayedActivity::Settled
        && history.iter().rev().find_map(|event| match event {
            crate::event::WorkflowEvent::WorkflowFailed { error, .. } => Some(error.as_str()),
            _ => None,
        }) == Some(letter_error)
}

/// Plan the activity tasks of a redrive (issue #3095).
///
/// The seal of a run closes each open task row. The history still waits for
/// these activities, so a reopened run needs one open row for each of them.
/// `closed` holds the `FAILED` activity rows of the run, newest first.
///
/// `letter` is the original task id and the activity name of an activity
/// dead letter. The redrive enqueues a new row for that activity. So the
/// plan never brings back a closed row of it. An earlier redrive of the same
/// activity can have left more than one such row.
///
/// A row with no activity id matches by name. It comes back only when one
/// pending activity of the name has no other row. A guess could run a
/// settled activity again.
#[must_use]
pub fn redrive_plan(
    history: &[crate::event::WorkflowEvent],
    letter: Option<(Uuid, &str)>,
    closed: &[ClosedActivityTask],
) -> RedrivePlan {
    let mut pending = pending_activities(history);
    let recorded = letter.and_then(|(task_id, _)| {
        closed
            .iter()
            .find(|row| row.task_id == task_id)
            .and_then(|row| row.activity_id)
    });
    let activity = match (recorded, letter) {
        (Some(id), _) if pending.iter().any(|(other, _)| *other == id) => {
            ReplayedActivity::Pending(id)
        }
        (Some(_), _) | (None, None) => ReplayedActivity::Settled,
        (None, Some((_, name))) => one_pending(&pending, name),
    };
    if let ReplayedActivity::Pending(id) = activity {
        pending.retain(|(other, _)| *other != id);
    }
    let others = || {
        closed
            .iter()
            .filter(|row| letter.is_none_or(|(task_id, _)| row.task_id != task_id))
    };
    let mut siblings = Vec::new();
    for row in others() {
        if let Some(id) = row.activity_id
            && let Some(at) = pending.iter().position(|(other, _)| *other == id)
        {
            pending.remove(at);
            siblings.push(row.task_id);
        }
    }
    for row in others().filter(|row| row.activity_id.is_none()) {
        if let ReplayedActivity::Pending(id) = one_pending(&pending, &row.activity_name) {
            pending.retain(|(other, _)| *other != id);
            siblings.push(row.task_id);
        }
    }
    RedrivePlan {
        recorded,
        activity,
        siblings,
    }
}

/// Default cap on the rows that one bulk operation acts on.
pub const DEFAULT_BULK_LIMIT: u32 = 100;
/// Maximum number of DLQ rows a single bulk operation can act on.
pub const MAX_BULK_LIMIT: u32 = 1000;

/// Default spread window for a full [`MAX_BULK_LIMIT`] redrive (issue #1832).
///
/// A smaller batch gets a smaller window. See [`redrive_spread_window`].
pub const DEFAULT_REDRIVE_SPREAD: std::time::Duration = std::time::Duration::from_secs(60);
/// Upper bound on an operator-set redrive spread, in seconds.
pub const MAX_REDRIVE_SPREAD_SECS: u64 = 3600;

/// Filter for bulk DLQ operations.
///
/// At least one substantive criterion (any of `activity_name`, `workflow_name`,
/// `queue_name`, `min_attempts`, `failed_after`, `failed_before`, or a cause
/// dimension) must be set. A filter with only `limit` or `dry_run` is considered
/// empty and rejected with 400 at the API layer.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct BulkDlqFilter {
    /// Exact match on `activity_name`.
    pub activity_name: Option<String>,
    /// Exact match on the workflow name of the parent execution.
    pub workflow_name: Option<String>,
    /// Exact match on `queue_name` (issue #613). SQL-expressible (real column),
    /// so it carries no compute-on-read cost. Lets an operator reproduce a
    /// `queue_name`-scoped aggregate facet exactly (AC5).
    #[serde(default)]
    pub queue_name: Option<String>,
    /// Inclusive lower bound on `attempts` (issue #613). SQL-expressible (real
    /// column), so it carries no compute-on-read cost. Mirrors the aggregate
    /// endpoint's `min_attempts` filter so a facet read there re-selects the
    /// same rows here (AC5).
    #[serde(default)]
    pub min_attempts: Option<i32>,
    /// Inclusive lower bound on `failed_at`.
    pub failed_after: Option<jiff::Timestamp>,
    /// Exclusive upper bound on `failed_at`.
    pub failed_before: Option<jiff::Timestamp>,
    /// Exact match on the derived [`error_class`] of the entry's error text
    /// (issue #613). Applied as a compute-on-read post-filter.
    #[serde(default)]
    pub error_class: Option<String>,
    /// Exact match on the derived [`dlq_reason`] class (issue #613). Applied
    /// as a compute-on-read post-filter.
    #[serde(default)]
    pub dlq_reason: Option<String>,
    /// Exact match on the derived [`failure_signature`] (issue #613). Applied
    /// as a compute-on-read post-filter.
    #[serde(default)]
    pub failure_signature: Option<String>,
    /// Cap on rows acted on per call. Defaults to 100, hard-capped at 1000.
    pub limit: Option<u32>,
    /// When `true`, return matching rows and count without writing.
    #[serde(default)]
    pub dry_run: bool,
    /// Replay only: the window, in seconds, over which replayed tasks
    /// become due (issue #1832). See [`redrive_spread_window`].
    #[serde(default)]
    pub spread_secs: Option<u64>,
}

impl BulkDlqFilter {
    /// Returns `true` if no substantive filter criterion is specified.
    ///
    /// `limit` and `dry_run` alone do not count as criteria.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.activity_name.is_none()
            && self.workflow_name.is_none()
            && self.queue_name.is_none()
            && self.min_attempts.is_none()
            && self.failed_after.is_none()
            && self.failed_before.is_none()
            && self.error_class.is_none()
            && self.dlq_reason.is_none()
            && self.failure_signature.is_none()
    }

    /// Returns `true` if any compute-on-read *cause* dimension is set
    /// (issue #613). When set, the SQL predicate cannot express the filter, so
    /// callers must load rows and post-filter via [`Self::cause_matches`].
    #[must_use]
    pub const fn has_cause_filter(&self) -> bool {
        self.error_class.is_some() || self.dlq_reason.is_some() || self.failure_signature.is_some()
    }

    /// Returns `true` if `error` satisfies every set cause dimension
    /// (issue #613). Unset dimensions never exclude, so a filter with no cause
    /// dimension matches every row.
    #[must_use]
    pub fn cause_matches(&self, error: &str) -> bool {
        self.error_class
            .as_ref()
            .is_none_or(|v| error_class(error) == *v)
            && self
                .dlq_reason
                .as_ref()
                .is_none_or(|v| dlq_reason(error) == *v)
            && self
                .failure_signature
                .as_ref()
                .is_none_or(|v| failure_signature(error) == *v)
    }

    /// Effective row limit: uses the provided value clamped to [1, 1000],
    /// defaulting to 100 when not set. Zero is treated as 1 so callers never
    /// get a silent no-op from `LIMIT 0`.
    #[must_use]
    pub fn effective_limit(&self) -> i64 {
        i64::from(
            self.limit
                .unwrap_or(DEFAULT_BULK_LIMIT)
                .clamp(1, MAX_BULK_LIMIT),
        )
    }
}

/// A single per-row failure within a bulk DLQ operation.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BulkDlqFailure {
    /// Dead-letter row ID that failed.
    pub id: String,
    /// Error message for this row.
    pub reason: String,
}

/// Structured result of a bulk DLQ replay or discard operation.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BulkDlqResult {
    /// Total rows matching the filter (before limit clip).
    pub matched: usize,
    /// Rows successfully acted on.
    pub acted_on: usize,
    /// Rows that matched but were skipped (e.g. already replayed concurrently).
    pub skipped: usize,
    /// IDs of rows successfully acted on.
    pub ids: Vec<String>,
    /// Whether this was a dry-run (no writes performed).
    pub dry_run: bool,
    /// Per-row failures that did not roll back other rows.
    pub failures: Vec<BulkDlqFailure>,
}

// ---------------------------------------------------------------------------
// Redrive (issue #510)
// ---------------------------------------------------------------------------

/// Filter for the operator redrive endpoint (`POST /dlq/redrive`, issue #510).
///
/// Selects dead-letter rows to re-enqueue with a fresh retry budget. At least
/// one substantive criterion must be set — a filter with only `max`/`dry_run`
/// is rejected with 400 at the API layer. The time bounds map onto the
/// `failed_at` column (`dead_lettered_after` → `>=`, `dead_lettered_before`
/// → `<`).
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct RedriveFilter {
    /// Exact match on `queue_name`.
    pub queue: Option<String>,
    /// Exact match on the workflow name of the owning execution.
    pub workflow_name: Option<String>,
    /// Inclusive lower bound on `failed_at`.
    pub dead_lettered_after: Option<Timestamp>,
    /// Exclusive upper bound on `failed_at`.
    pub dead_lettered_before: Option<Timestamp>,
    /// Case-insensitive substring match on the `error` column.
    pub error_contains: Option<String>,
    /// Explicit set of dead-letter row IDs to target.
    pub dead_letter_ids: Option<Vec<Uuid>>,
    /// Cap on rows redriven per call. Defaults to 100, hard-capped at 1000.
    pub max: Option<u32>,
    /// When `true`, return matching rows and count without writing.
    #[serde(default)]
    pub dry_run: bool,
    /// The window, in seconds, over which redriven tasks become due
    /// (issue #1832). See [`redrive_spread_window`].
    #[serde(default)]
    pub spread_secs: Option<u64>,
}

impl RedriveFilter {
    /// Returns `true` if no substantive filter criterion is specified.
    ///
    /// `max` and `dry_run` alone do not count as criteria.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.queue.is_none()
            && self.workflow_name.is_none()
            && self.dead_lettered_after.is_none()
            && self.dead_lettered_before.is_none()
            && self.error_contains.is_none()
            && self.dead_letter_ids.as_ref().is_none_or(Vec::is_empty)
    }

    /// Effective row cap: the provided `max` clamped to `[1, MAX_BULK_LIMIT]`,
    /// defaulting to `DEFAULT_BULK_LIMIT`. Zero is treated as 1 so callers never
    /// get a silent no-op from `LIMIT 0`.
    #[must_use]
    pub fn effective_max(&self) -> i64 {
        i64::from(
            self.max
                .unwrap_or(DEFAULT_BULK_LIMIT)
                .clamp(1, MAX_BULK_LIMIT),
        )
    }
}

/// Structured result of a redrive operation (issue #510).
///
/// `matched` vs `redriven` makes silent truncation impossible: when the filter
/// matches more rows than `max`, the operator sees there is more to do.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RedriveResult {
    /// Total rows matching the filter across the shard, before the `max` clip.
    pub matched: usize,
    /// Rows re-enqueued with a fresh retry budget.
    pub redriven: usize,
    /// Rows that matched but were a no-op (already redriven / execution already
    /// progressed). Reported, never a duplicate enqueue.
    pub skipped: usize,
    /// Rows rejected with a clear error (e.g. owning execution is COMPLETED).
    pub failed: usize,
    /// IDs of rows actually redriven (in dry-run, the bounded sample that would
    /// be redriven).
    pub ids: Vec<String>,
    /// Whether this was a dry-run (no writes performed).
    pub dry_run: bool,
    /// Per-row rejections that did not roll back other rows.
    pub failures: Vec<BulkDlqFailure>,
}

/// The window over which a bulk redrive of `rows` rows spreads its tasks
/// (issue #1832).
///
/// `Some(secs)` sets the window, capped at [`MAX_REDRIVE_SPREAD_SECS`].
/// `Some(0)` makes every task due at once. `None` scales
/// [`DEFAULT_REDRIVE_SPREAD`] by `rows / MAX_BULK_LIMIT`. So a full batch
/// spreads over 60 s, and one row waits at most 60 ms.
#[must_use]
pub fn redrive_spread_window(spread_secs: Option<u64>, rows: usize) -> std::time::Duration {
    spread_secs.map_or_else(
        || {
            let rows = u32::try_from(rows)
                .unwrap_or(MAX_BULK_LIMIT)
                .min(MAX_BULK_LIMIT);
            DEFAULT_REDRIVE_SPREAD * rows / MAX_BULK_LIMIT
        },
        |secs| std::time::Duration::from_secs(secs.min(MAX_REDRIVE_SPREAD_SECS)),
    )
}

/// The offset of row `index` of `count` inside `window` (issue #1832).
///
/// The window has `count` equal slots. Row `index` lands in slot `index`,
/// and `seed` sets its place inside that slot. So the rows cover the window
/// evenly, and no two rows become due in lockstep.
#[must_use]
pub fn redrive_spread_offset(
    index: usize,
    count: usize,
    window: std::time::Duration,
    seed: u64,
) -> std::time::Duration {
    let count = u128::try_from(count.max(1)).unwrap_or(u128::MAX);
    let index = u128::try_from(index).unwrap_or(u128::MAX);
    let nanos = spread_offset_nanos(index, count, window.as_nanos(), mix64(seed));
    std::time::Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
}

/// The offset of slot `index` of `count` in a window of `window` ns.
///
/// The jitter is `floor(slot * mix / 2^64)`, so it is below one slot. The
/// product `slot * mix` can pass `u128::MAX` for a long window. The code
/// therefore splits `slot` at bit 64, and no step can overflow.
/// `formal/verus/src/dlq_spread.rs` proves both claims for every input.
///
/// `count` must not be 0.
pub(crate) fn spread_offset_nanos(index: u128, count: u128, window: u128, mix: u64) -> u128 {
    let slot = window / count;
    let mix = u128::from(mix);
    let high = (slot >> 64) * mix;
    let low = ((slot & u128::from(u64::MAX)) * mix) >> 64;
    slot.saturating_mul(index).saturating_add(high + low)
}

/// The `scheduled_at` for each row of a bulk redrive (issue #1832).
///
/// Row `index` becomes due at `now` plus its [`redrive_spread_offset`]. The
/// row id seeds the jitter. A zero window gives `None` for every row, so
/// each task keeps the default, immediate `scheduled_at`.
#[must_use]
pub fn redrive_schedule(
    now: Timestamp,
    window: std::time::Duration,
    ids: &[Uuid],
) -> Vec<Option<Timestamp>> {
    if window.is_zero() {
        return vec![None; ids.len()];
    }
    ids.iter()
        .enumerate()
        .map(|(index, id)| {
            let (high, low) = id.as_u64_pair();
            let offset = redrive_spread_offset(index, ids.len(), window, high ^ low);
            jiff::SignedDuration::try_from(offset)
                .ok()
                .and_then(|offset| now.checked_add(offset).ok())
        })
        .collect()
}

/// The `SplitMix64` finalizer. It spreads close seeds over all of `u64`.
///
/// It is a bijection. `formal/verus/src/mixers.rs` proves it.
pub(crate) const fn mix64(seed: u64) -> u64 {
    let mut z = seed;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Outcome of redriving a single dead-letter entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedriveOutcome {
    /// The entry was re-enqueued; carries the new task-queue row id.
    Redriven(Uuid),
    /// The entry was a no-op (missing row, or owning execution already running).
    Skipped,
}

/// Escape `%` and `_` so an operator-supplied substring is matched literally by
/// a SQL `ILIKE` pattern.
#[must_use]
pub fn escape_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if matches!(ch, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Typed dead-letter reason for engine-authored DLQ entries.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type")]
pub enum DeadLetterReason {
    /// Workflow history reached the operator-configured hard cap without
    /// author code explicitly rotating via `continue_as_new`.
    HistoryCapExceeded {
        count: u64,
        cap: u64,
        workflow_type: String,
    },
    /// Stored workflow history reached the byte hard cap (issue #1804).
    /// `bytes` is the sum of `pg_column_size(event_data)` for the run.
    /// `cap` is the configured byte cap.
    HistoryBytesCapExceeded {
        bytes: u64,
        cap: u64,
        workflow_type: String,
    },
    /// A task crashed the worker process `crash_strikes` times in a row
    /// (issue #367). The orphan-reclaim scanner quarantined it instead of
    /// re-dispatching it to crash another worker. `last_worker_id` is the
    /// worker that held the row when the final strike was observed.
    PoisonPill {
        crash_strikes: i32,
        last_worker_id: Option<String>,
    },
    /// A workflow-task dispatch did not complete or suspend within the
    /// `workflow_task_timeout` budget `task_timeout_strikes` times in a row
    /// (issue #494). The worker reclaimed the concurrency slot on each
    /// occasion; after hitting the threshold the task was quarantined rather
    /// than re-queued indefinitely.
    ///
    /// `timeout_secs` is the configured budget (whole seconds) at quarantine
    /// time. `task_timeout_strikes` is the in-process consecutive-timeout
    /// count that triggered escalation.
    WorkflowTaskTimeout {
        task_timeout_strikes: i32,
        timeout_secs: u64,
    },
    /// A completion-callback delivery (issue #605) exhausted its configured
    /// retry budget without ever receiving a 2xx response. This differs from
    /// clean task-retry exhaustion. A redrive has no `harvest_task_queue` row or
    /// workflow execution to reactivate. An operator-triggered redrive resets
    /// the *same* `harvest_completion_deliveries` row
    /// (`completion_callback::redrive_delivery`) to `PENDING`. The scanner then
    /// re-attempts it with the same `delivery_id`.
    CallbackDeliveryExhausted {
        delivery_id: Uuid,
        attempts: i32,
        last_status: Option<u16>,
        target: String,
    },
}

impl std::fmt::Display for DeadLetterReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match serde_json::to_string(self) {
            Ok(json) => f.write_str(&json),
            Err(_) => f.write_str("DeadLetterReasonSerializationFailed"),
        }
    }
}

impl DeadLetterReason {
    /// Stable, low-cardinality `snake_case` class name for this quarantine
    /// reason (issue #613). This is the value the `dlq_reason` aggregation
    /// dimension and bulk-filter dimension key on.
    #[must_use]
    pub const fn reason_class(&self) -> &'static str {
        match self {
            Self::HistoryCapExceeded { .. } => "history_cap_exceeded",
            Self::HistoryBytesCapExceeded { .. } => "history_bytes_cap_exceeded",
            Self::PoisonPill { .. } => "poison_pill",
            Self::WorkflowTaskTimeout { .. } => "workflow_task_timeout",
            Self::CallbackDeliveryExhausted { .. } => "callback_delivery_exhausted",
        }
    }

    /// `PascalCase` serde `"type"` tag for this reason, used as the derived
    /// `error_class` for an engine-authored quarantine entry (issue #613).
    #[must_use]
    pub const fn type_tag(&self) -> &'static str {
        match self {
            Self::HistoryCapExceeded { .. } => "HistoryCapExceeded",
            Self::HistoryBytesCapExceeded { .. } => "HistoryBytesCapExceeded",
            Self::PoisonPill { .. } => "PoisonPill",
            Self::WorkflowTaskTimeout { .. } => "WorkflowTaskTimeout",
            Self::CallbackDeliveryExhausted { .. } => "CallbackDeliveryExhausted",
        }
    }
}

// ---------------------------------------------------------------------------
// Root-cause aggregation (issue #385)
// ---------------------------------------------------------------------------
//
// The DLQ aggregation endpoint answers the first incident question of an
// operator: what is the shape of this fire? It groups dead-letter rows along
// a small, named set of dimensions. It returns per-group counts plus a few
// representative `dead_letter_id`s. It is a read-path-only feature: no new
// `WorkflowEvent` variants and no schema change.
//
// **Signature derivation choice.** `harvest_dead_letters.error` is freeform
// `TEXT`, so grouping on the raw column yields a long tail of singletons. This
// slice implements the *compute-on-read normalized substring* option, the
// zero-migration choice in the issue. [`failure_signature`] takes the first
// line of the error. It normalizes dynamic runs (UUIDs, long hex strings, and
// decimal integers) to fixed placeholders. It truncates to
// [`SIGNATURE_MAX_LEN`] characters. It is a pure function of the error text.
// So the same root cause aggregates identically across queries and shards.

/// Maximum length of a derived failure signature, in characters.
pub const SIGNATURE_MAX_LEN: usize = 200;

/// Default cap on the number of groups returned by an aggregation query.
pub const DEFAULT_LIMIT_GROUPS: u32 = 50;
/// Hard ceiling on `limit_groups`.
pub const MAX_LIMIT_GROUPS: u32 = 500;
/// Default number of sample `dead_letter_id`s included per group.
pub const DEFAULT_SAMPLES_PER_GROUP: u32 = 3;
/// Hard ceiling on `samples_per_group`.
pub const MAX_SAMPLES_PER_GROUP: u32 = 10;

const PLACEHOLDER_UUID: &str = "<UUID>";
const PLACEHOLDER_HEX: &str = "<HEX>";
const PLACEHOLDER_NUM: &str = "<NUM>";

/// Derive a stable, deterministic failure signature from a freeform DLQ error.
///
/// The signature is the first line of `error`. Dynamic runs (UUIDs, long hex
/// strings, and decimal integers) become fixed placeholders. The result is
/// truncated to [`SIGNATURE_MAX_LEN`] characters. It is a pure function
/// of its input, so it is identical across queries and across shards for the
/// same root-cause error text (issue #385).
#[must_use]
pub fn failure_signature(error: &str) -> String {
    let first_line = error.lines().next().unwrap_or("").trim();
    let normalized = normalize_dynamic_runs(first_line);
    truncate_chars(normalized.trim(), SIGNATURE_MAX_LEN)
}

/// Maximum length of a derived `error_class`, in characters.
pub const ERROR_CLASS_MAX_LEN: usize = 80;

/// Classify a DLQ `error` string into a low-cardinality *reason* class
/// (issue #613).
///
/// Engine-authored quarantine entries serialize a tagged [`DeadLetterReason`]
/// as their `error` (see `dead_letter`'s callers); those map to the reason's
/// stable `snake_case` [`DeadLetterReason::reason_class`]. Every other error is
/// retry exhaustion and maps to `"retry_exhaustion"`. Such an error is a plain
/// `Err(String)` or a typed activity-failure envelope. No production path
/// dead-letters a plain retry-exhausted activity, but tests and embedders can.
/// Pure and deterministic: identical across queries and
/// shards for the same input.
#[must_use]
pub fn dlq_reason(error: &str) -> String {
    serde_json::from_str::<DeadLetterReason>(error).map_or_else(
        |_| "retry_exhaustion".to_string(),
        |reason| reason.reason_class().to_string(),
    )
}

/// Classify a DLQ `error` string into a low-cardinality *error class*
/// (issue #613).
///
/// Resolution order:
/// 1. A typed activity-failure envelope → its stable `error_type` (e.g.
///    `"CircuitOpen"`, `"HandlerPanic"`).
/// 2. A tagged [`DeadLetterReason`] → its `PascalCase` [`DeadLetterReason::type_tag`].
/// 3. Otherwise → the normalized leading token of the first line (dynamic
///    runs collapsed to placeholders).
///
/// The result is truncated to [`ERROR_CLASS_MAX_LEN`] characters. Pure and
/// deterministic: identical across queries and shards for the same input.
///
/// An empty `error` yields an empty-string class, which the bulk-filter
/// validator rejects with `400`. That input is degenerate: production `error`
/// is NOT NULL and carries a tagged reason or a non-empty message.
#[must_use]
pub fn error_class(error: &str) -> String {
    // Every branch returns a trimmed value. So a padded `error_type` facet key
    // round-trips through the trimming bulk-filter validator (issue #613). A
    // facet key from this classifier, fed back as a `BulkDlqFilter` cause
    // dimension, must re-select the same rows.
    if let Some(failure) = crate::failure::parse_typed_payload(error) {
        return truncate_chars(failure.error_type.trim(), ERROR_CLASS_MAX_LEN);
    }
    if let Ok(reason) = serde_json::from_str::<DeadLetterReason>(error) {
        return reason.type_tag().to_string();
    }
    let first_line = error.lines().next().unwrap_or("").trim();
    let token = first_line.split_whitespace().next().unwrap_or("");
    truncate_chars(&normalize_token(token), ERROR_CLASS_MAX_LEN)
}

fn truncate_chars(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        s.chars().take(max).collect()
    }
}

const fn is_token_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'
}

fn normalize_dynamic_runs(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut token = String::new();
    for ch in input.chars() {
        if is_token_char(ch) {
            token.push(ch);
        } else {
            if !token.is_empty() {
                out.push_str(&normalize_token(&token));
                token.clear();
            }
            out.push(ch);
        }
    }
    if !token.is_empty() {
        out.push_str(&normalize_token(&token));
    }
    out
}

fn normalize_token(token: &str) -> String {
    if is_uuid(token) {
        return PLACEHOLDER_UUID.to_string();
    }
    if is_hex_run(token) {
        return PLACEHOLDER_HEX.to_string();
    }
    replace_digit_runs(token)
}

fn is_uuid(token: &str) -> bool {
    let bytes = token.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    bytes.iter().enumerate().all(|(i, b)| {
        if matches!(i, 8 | 13 | 18 | 23) {
            *b == b'-'
        } else {
            b.is_ascii_hexdigit()
        }
    })
}

fn is_hex_run(token: &str) -> bool {
    if let Some(body) = token
        .strip_prefix("0x")
        .or_else(|| token.strip_prefix("0X"))
    {
        return !body.is_empty() && body.bytes().all(|b| b.is_ascii_hexdigit());
    }
    // Plain hex: require length >= 8, so short words stay as they are. Also
    // require at least one hex letter (a-f/A-F). Then a pure decimal string of
    // 8 or more digits falls through to replace_digit_runs, not <HEX>.
    token.len() >= 8
        && token.bytes().all(|b| b.is_ascii_hexdigit())
        && token
            .bytes()
            .any(|b| matches!(b, b'a'..=b'f' | b'A'..=b'F'))
}

fn replace_digit_runs(token: &str) -> String {
    let mut out = String::with_capacity(token.len());
    let mut in_digits = false;
    for ch in token.chars() {
        if ch.is_ascii_digit() {
            if !in_digits {
                out.push_str(PLACEHOLDER_NUM);
                in_digits = true;
            }
        } else {
            in_digits = false;
            out.push(ch);
        }
    }
    out
}

/// A dimension the DLQ aggregation can group on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DlqGroupDimension {
    /// Workflow name of the owning execution (resolved via `workflow_exec_id`).
    WorkflowName,
    /// Activity name recorded on the dead-letter row.
    ActivityName,
    /// Task queue name.
    QueueName,
    /// Task type (`WORKFLOW` / `ACTIVITY`).
    TaskType,
    /// `failed_at` truncated to the configured [`TimeBucketGranularity`].
    TimeBucket,
    /// Derived [`failure_signature`] of the error text.
    FailureSignature,
    /// Derived [`dlq_reason`] class of the error text (issue #613).
    DlqReason,
    /// Derived [`error_class`] of the error text (issue #613).
    ErrorClass,
}

impl DlqGroupDimension {
    /// Wire name used in query parameters and response keys.
    #[must_use]
    pub const fn as_wire(self) -> &'static str {
        match self {
            Self::WorkflowName => "workflow_name",
            Self::ActivityName => "activity_name",
            Self::QueueName => "queue_name",
            Self::TaskType => "task_type",
            Self::TimeBucket => "time_bucket",
            Self::FailureSignature => "failure_signature",
            Self::DlqReason => "dlq_reason",
            Self::ErrorClass => "error_class",
        }
    }

    /// Parse a dimension from its wire name, or `None` if unknown.
    #[must_use]
    pub fn from_wire(s: &str) -> Option<Self> {
        Some(match s {
            "workflow_name" => Self::WorkflowName,
            "activity_name" => Self::ActivityName,
            "queue_name" => Self::QueueName,
            "task_type" => Self::TaskType,
            "time_bucket" => Self::TimeBucket,
            "failure_signature" => Self::FailureSignature,
            "dlq_reason" => Self::DlqReason,
            "error_class" => Self::ErrorClass,
            _ => return None,
        })
    }
}

/// Granularity of the `time_bucket` `group_by` dimension.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeBucketGranularity {
    /// Truncate `failed_at` to the hour.
    Hour,
    /// Truncate `failed_at` to the day.
    Day,
}

impl TimeBucketGranularity {
    /// Format a timestamp into its bucket key.
    #[must_use]
    pub fn format(self, ts: Timestamp) -> String {
        match self {
            Self::Hour => ts.strftime("%Y-%m-%dT%H:00:00Z").to_string(),
            Self::Day => ts.strftime("%Y-%m-%d").to_string(),
        }
    }
}

/// Parsed, validated parameters for a DLQ aggregation query.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DlqAggregateParams {
    /// Ordered, de-duplicated grouping dimensions (hierarchical key).
    pub group_by: Vec<DlqGroupDimension>,
    /// Granularity for the `time_bucket` dimension.
    pub time_bucket: TimeBucketGranularity,
    /// Filter: exact workflow name (applied before grouping).
    pub workflow_name: Option<String>,
    /// Filter: exact activity name.
    pub activity_name: Option<String>,
    /// Filter: exact queue name.
    pub queue_name: Option<String>,
    /// Filter: exact task type (`"activity"` or `"workflow"`, case-insensitive).
    pub task_type: Option<String>,
    /// Filter: inclusive lower bound on `failed_at`.
    pub since: Option<Timestamp>,
    /// Filter: exclusive upper bound on `failed_at`.
    pub until: Option<Timestamp>,
    /// Filter: minimum number of attempts.
    pub min_attempts: Option<i32>,
    /// Cap on returned groups; long tail rolls into `_other`.
    pub limit_groups: u32,
    /// Number of sample `dead_letter_id`s per group.
    pub samples_per_group: u32,
}

impl Default for DlqAggregateParams {
    fn default() -> Self {
        Self {
            group_by: Vec::new(),
            time_bucket: TimeBucketGranularity::Hour,
            workflow_name: None,
            activity_name: None,
            queue_name: None,
            task_type: None,
            since: None,
            until: None,
            min_attempts: None,
            limit_groups: DEFAULT_LIMIT_GROUPS,
            samples_per_group: DEFAULT_SAMPLES_PER_GROUP,
        }
    }
}

impl DlqAggregateParams {
    /// Parse and validate query-string pairs into aggregation parameters.
    ///
    /// `now` anchors relative durations (e.g. `since=24h`). Unknown query keys
    /// are ignored (forward-compatible). An invalid value for a known key
    /// returns `Err(message)`, so the caller can answer `400 Bad Request` and
    /// not silently match nothing. Examples are an unknown `group_by`
    /// dimension, a malformed duration, or an out-of-range
    /// `limit_groups`/`samples_per_group`.
    ///
    /// # Errors
    ///
    /// Returns a human-readable error message string on any invalid parameter
    /// value, or when no `group_by` dimension is supplied.
    pub fn from_query_pairs(pairs: &[(String, String)], now: Timestamp) -> Result<Self, String> {
        let mut params = Self::default();

        for (key, value) in pairs {
            match key.as_str() {
                "group_by" => {
                    let dim = DlqGroupDimension::from_wire(value.trim()).ok_or_else(|| {
                        format!(
                            "unknown group_by dimension '{value}'; expected one of: \
                             workflow_name, activity_name, queue_name, task_type, \
                             time_bucket, failure_signature, dlq_reason, error_class"
                        )
                    })?;
                    if !params.group_by.contains(&dim) {
                        params.group_by.push(dim);
                    }
                }
                "time_bucket" => {
                    params.time_bucket = match value.trim() {
                        "hour" => TimeBucketGranularity::Hour,
                        "day" => TimeBucketGranularity::Day,
                        other => {
                            return Err(format!(
                                "invalid time_bucket '{other}'; expected 'hour' or 'day'"
                            ));
                        }
                    };
                }
                "workflow_name" => set_filter(&mut params.workflow_name, value),
                "activity_name" => set_filter(&mut params.activity_name, value),
                "queue_name" => set_filter(&mut params.queue_name, value),
                "task_type" => {
                    let v = value.trim();
                    if !v.eq_ignore_ascii_case("activity") && !v.eq_ignore_ascii_case("workflow") {
                        return Err(format!(
                            "invalid task_type '{v}'; expected 'activity' or 'workflow'"
                        ));
                    }
                    params.task_type = Some(v.to_string());
                }
                "since" => params.since = Some(parse_instant("since", value, now)?),
                "until" => params.until = Some(parse_instant("until", value, now)?),
                "min_attempts" => {
                    let n: i32 = value.trim().parse().map_err(|_| {
                        format!("invalid min_attempts '{value}'; expected a non-negative integer")
                    })?;
                    if n < 0 {
                        return Err(format!(
                            "invalid min_attempts '{value}'; expected a non-negative integer"
                        ));
                    }
                    params.min_attempts = Some(n);
                }
                "limit_groups" => {
                    let n: u32 = value.trim().parse().map_err(|_| {
                        format!(
                            "invalid limit_groups '{value}'; expected an integer in [1, {MAX_LIMIT_GROUPS}]"
                        )
                    })?;
                    if !(1..=MAX_LIMIT_GROUPS).contains(&n) {
                        return Err(format!(
                            "invalid limit_groups '{value}'; expected an integer in [1, {MAX_LIMIT_GROUPS}]"
                        ));
                    }
                    params.limit_groups = n;
                }
                "samples_per_group" => {
                    let n: u32 = value.trim().parse().map_err(|_| {
                        format!(
                            "invalid samples_per_group '{value}'; expected an integer in [0, {MAX_SAMPLES_PER_GROUP}]"
                        )
                    })?;
                    if n > MAX_SAMPLES_PER_GROUP {
                        return Err(format!(
                            "invalid samples_per_group '{value}'; expected an integer in [0, {MAX_SAMPLES_PER_GROUP}]"
                        ));
                    }
                    params.samples_per_group = n;
                }
                _ => {}
            }
        }

        if params.group_by.is_empty() {
            return Err("at least one group_by dimension is required".to_string());
        }

        Ok(params)
    }
}

fn set_filter(slot: &mut Option<String>, value: &str) {
    let trimmed = value.trim();
    if !trimmed.is_empty() {
        *slot = Some(trimmed.to_string());
    }
}

/// Parse `value` as an RFC 3339 instant, or as a duration before `now`,
/// such as `24h`.
///
/// # Errors
///
/// Returns a message that names `field` when `value` is neither form.
pub fn parse_instant(field: &str, value: &str, now: Timestamp) -> Result<Timestamp, String> {
    let trimmed = value.trim();
    if let Ok(parsed) = crate::time::parse::rfc3339(trimmed) {
        return Ok(parsed);
    }
    if let Some(dur) = crate::task_duration(trimmed)
        && let Ok(dur) = jiff::SignedDuration::try_from(dur)
        && let Ok(at) = now.checked_sub(dur)
    {
        return Ok(at);
    }
    Err(format!(
        "invalid {field} '{value}'; expected an RFC 3339 timestamp or a relative \
         duration like '24h'"
    ))
}

/// A single grouped result with its raw (per-dimension) key, used internally
/// before the key is rendered to JSON. Shared by the per-shard DB aggregator
/// and the cross-shard merge.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DlqRawGroup {
    /// Per-dimension values aligned with [`DlqAggregateParams::group_by`].
    /// `None` represents a missing/null dimension value (e.g. no activity name).
    pub key: Vec<Option<String>>,
    /// Number of DLQ rows in this group.
    pub count: i64,
    /// Earliest `failed_at` in the group.
    pub first_seen: Option<Timestamp>,
    /// Latest `failed_at` in the group.
    pub last_seen: Option<Timestamp>,
    /// Representative `dead_letter_id`s (capped at `samples_per_group`).
    pub sample_ids: Vec<String>,
}

/// Per-shard partial aggregate, merged across shards by [`merge_dlq_aggregates`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DlqAggregatePartial {
    /// Total DLQ rows on this shard, before filters.
    pub total: i64,
    /// DLQ rows on this shard matching the filters, before grouping.
    pub filtered_total: i64,
    /// Per-group partial counts on this shard.
    pub groups: Vec<DlqRawGroup>,
}

/// One group in the merged aggregation response.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DlqGroup {
    /// Hierarchical key: a JSON object mapping each grouping dimension to its
    /// value, or `{"_other": true}` for the long-tail rollup row.
    pub key: serde_json::Value,
    /// Number of DLQ rows in this group, summed across shards.
    pub count: i64,
    /// Earliest `failed_at` across shards (omitted for the `_other` row).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_seen: Option<Timestamp>,
    /// Latest `failed_at` across shards (omitted for the `_other` row).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_seen: Option<Timestamp>,
    /// Representative `dead_letter_id`s, taken from any shard.
    pub sample_dead_letter_ids: Vec<String>,
}

/// The full DLQ aggregation response.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DlqAggregateResponse {
    /// Total DLQ rows across all shards, before filters.
    pub total: i64,
    /// DLQ rows across all shards matching the filters, before grouping.
    pub filtered_total: i64,
    /// Returned groups, ordered by descending count.
    pub groups: Vec<DlqGroup>,
    /// `true` when the long tail was rolled into an `_other` group.
    pub truncated: bool,
}

fn min_instant(a: Option<Timestamp>, b: Option<Timestamp>) -> Option<Timestamp> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn max_instant(a: Option<Timestamp>, b: Option<Timestamp>) -> Option<Timestamp> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn render_group_key(params: &DlqAggregateParams, key: &[Option<String>]) -> serde_json::Value {
    let mut obj = serde_json::Map::with_capacity(key.len());
    for (dim, value) in params.group_by.iter().zip(key.iter()) {
        let v = value
            .clone()
            .map_or(serde_json::Value::Null, serde_json::Value::String);
        obj.insert(dim.as_wire().to_string(), v);
    }
    serde_json::Value::Object(obj)
}

/// Bounded-cardinality "top-N + other" rollup shared by every grouped
/// aggregation read model in this codebase (DLQ aggregation here, and the
/// workflow-count fleet snapshot in `autumn-harvest-plugin`).
///
/// `groups` is sorted descending by `count_of` (ties broken by `key`,
/// ascending) and truncated to `limit`. A dropped tail with a positive summed
/// count folds into one rollup entry from `make_other`, and the returned
/// `bool` is `true`. A truncation that only drops zero-count entries reports
/// `false` and appends no rollup row. Real `COUNT(*)` rows are always `>= 1`,
/// so that never happens for them. The rule keeps the helper exact for a
/// future caller with synthetic zero-count groups. Per-group counts always reconcile to the
/// pre-rollup total either way.
#[must_use]
pub fn rollup_top_n<K: Ord, A, T>(
    mut groups: Vec<(K, A)>,
    limit: usize,
    count_of: impl Fn(&A) -> i64,
    to_entry: impl Fn(K, A) -> T,
    make_other: impl FnOnce(i64) -> T,
) -> (Vec<T>, bool) {
    groups.sort_by(|a, b| {
        count_of(&b.1)
            .cmp(&count_of(&a.1))
            .then_with(|| a.0.cmp(&b.0))
    });

    if groups.len() <= limit {
        return (
            groups.into_iter().map(|(k, a)| to_entry(k, a)).collect(),
            false,
        );
    }

    let other_count: i64 = groups[limit..].iter().map(|(_, a)| count_of(a)).sum();
    let mut out: Vec<T> = groups.drain(..limit).map(|(k, a)| to_entry(k, a)).collect();
    let truncated = other_count > 0;
    if truncated {
        out.push(make_other(other_count));
    }
    (out, truncated)
}

/// Merge per-shard partial aggregates into a single response.
///
/// Counts sum across shards; `first_seen`/`last_seen` take the global min/max;
/// sample IDs are taken from any shard up to `samples_per_group`. Groups are
/// ordered by descending count (ties broken by key for determinism). Past
/// `limit_groups` distinct groups, the long tail rolls into a single
/// `{"_other": true}` group, and `truncated` is set to `true`. So the per-group
/// counts reconcile to `filtered_total`.
#[must_use]
pub fn merge_dlq_aggregates(
    params: &DlqAggregateParams,
    partials: Vec<DlqAggregatePartial>,
) -> DlqAggregateResponse {
    let mut total = 0i64;
    let mut filtered_total = 0i64;
    let mut merged: HashMap<Vec<Option<String>>, DlqRawGroup> = HashMap::new();

    for partial in partials {
        total += partial.total;
        filtered_total += partial.filtered_total;
        for group in partial.groups {
            let DlqRawGroup {
                key,
                count,
                first_seen,
                last_seen,
                sample_ids,
            } = group;
            let entry = merged.entry(key.clone()).or_insert_with(|| DlqRawGroup {
                key,
                count: 0,
                first_seen: None,
                last_seen: None,
                sample_ids: Vec::new(),
            });
            entry.count += count;
            entry.first_seen = min_instant(entry.first_seen, first_seen);
            entry.last_seen = max_instant(entry.last_seen, last_seen);
            for id in sample_ids {
                if entry.sample_ids.len() < params.samples_per_group as usize {
                    entry.sample_ids.push(id);
                }
            }
        }
    }

    let groups: Vec<(Vec<Option<String>>, DlqRawGroup)> = merged.into_iter().collect();
    let limit = params.limit_groups as usize;

    let (groups, truncated) = rollup_top_n(
        groups,
        limit,
        |group| group.count,
        |key, group| DlqGroup {
            key: render_group_key(params, &key),
            count: group.count,
            first_seen: group.first_seen,
            last_seen: group.last_seen,
            sample_dead_letter_ids: group.sample_ids,
        },
        |other_count| DlqGroup {
            key: serde_json::json!({ "_other": true }),
            count: other_count,
            first_seen: None,
            last_seen: None,
            sample_dead_letter_ids: Vec::new(),
        },
    );

    DlqAggregateResponse {
        total,
        filtered_total,
        groups,
        truncated,
    }
}

/// A single loaded `harvest_dead_letters` row, in the shape
/// [`aggregate_dead_letters`] selects it: `(id, workflow_exec_id,
/// activity_name, queue_name, task_type, failed_at, error)`.
///
/// It is `pub` so code outside this module can call
/// [`group_dead_letter_rows`]. The `dlq_aggregate_profile` benchmark harness
/// drives it directly, without a database.
pub type AggregateRow = (
    Uuid,
    Option<Uuid>,
    Option<String>,
    String,
    String,
    Timestamp,
    String,
);

/// Group already-loaded DLQ rows by the requested dimensions.
///
/// Pure and DB-free: the derived [`failure_signature`]/[`dlq_reason`]/
/// [`error_class`] classification, the per-row grouping key, and the count/
/// first-seen/last-seen/sample-id bookkeeping are all in-memory work with no
/// I/O. [`aggregate_dead_letters`] (real DB rows) and the
/// `dlq_aggregate_profile` benchmark harness (a synthetic incident-shaped
/// batch) share it verbatim. So both exercise byte-identical code. See
/// `benches/dlq_aggregate_profile.rs` and `docs/performance-dlq-aggregate.md`.
///
/// It deliberately uses `entry(key.clone())`, not a `get_mut`-first lookup.
/// A `get_mut`-first rewrite saved ~6% instructions on a hit-heavy workload
/// (few groups, many rows: the intended "DLQ flood" triage). But `group_by` is
/// fully caller-controlled. The same rewrite *cost* ~4.5% instructions on an
/// adversarial miss-heavy workload. An example is `[ActivityName]` on a fleet
/// with many distinct activity names. `get_mut` plus a fallback `insert` pays
/// two hash+probe passes on every miss; `entry()` pays one. The per-row cost
/// of `entry()` does not depend on the hit/miss ratio. For a caller-facing
/// endpoint, that matters more than a gain on one input shape. See the
/// "Negative result" section of `docs/performance-dlq-aggregate.md`.
#[must_use]
#[allow(
    clippy::implicit_hasher,
    reason = "internal aggregation helper with one caller using the default hasher; no genuine multi-hasher use case"
)]
pub fn group_dead_letter_rows(
    rows: Vec<AggregateRow>,
    params: &DlqAggregateParams,
    workflow_names: &HashMap<Uuid, String>,
) -> HashMap<Vec<Option<String>>, DlqRawGroup> {
    let mut groups: HashMap<Vec<Option<String>>, DlqRawGroup> = HashMap::new();
    for (id, exec_id, activity_name, queue_name, task_type, failed_at, error) in rows {
        let key: Vec<Option<String>> = params
            .group_by
            .iter()
            .map(|dim| match dim {
                DlqGroupDimension::WorkflowName => {
                    exec_id.and_then(|e| workflow_names.get(&e).cloned())
                }
                DlqGroupDimension::ActivityName => activity_name.clone(),
                DlqGroupDimension::QueueName => Some(queue_name.clone()),
                DlqGroupDimension::TaskType => Some(task_type.clone()),
                DlqGroupDimension::TimeBucket => Some(params.time_bucket.format(failed_at)),
                DlqGroupDimension::FailureSignature => Some(failure_signature(&error)),
                DlqGroupDimension::DlqReason => Some(dlq_reason(&error)),
                DlqGroupDimension::ErrorClass => Some(error_class(&error)),
            })
            .collect();

        let entry = groups.entry(key.clone()).or_insert_with(|| DlqRawGroup {
            key,
            count: 0,
            first_seen: None,
            last_seen: None,
            sample_ids: Vec::new(),
        });
        entry.count += 1;
        entry.first_seen = min_instant(entry.first_seen, Some(failed_at));
        entry.last_seen = max_instant(entry.last_seen, Some(failed_at));
        if entry.sample_ids.len() < params.samples_per_group as usize {
            entry.sample_ids.push(id.to_string());
        }
    }
    groups
}

#[cfg(test)]
mod replayed_activity_tests {
    use super::{
        ClosedActivityTask, ReplayedActivity, is_activity_quarantine, redrive_plan,
        replayed_activity,
    };
    use crate::event::WorkflowEvent;
    use crate::types::ActivityExecId;

    fn scheduled(activity_id: ActivityExecId, name: &str) -> WorkflowEvent {
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: name.to_owned(),
            input: serde_json::Value::Null,
            queue: "default".to_owned(),
            result_cap: None,
        }
    }

    fn completed(activity_id: ActivityExecId) -> WorkflowEvent {
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::Value::Null,
        }
    }

    #[test]
    fn the_one_pending_activity_of_the_name_is_replayed() {
        let (done, open) = (ActivityExecId::new(), ActivityExecId::new());
        let history = [
            scheduled(done, "send"),
            completed(done),
            scheduled(open, "send"),
            scheduled(ActivityExecId::new(), "other"),
        ];
        assert_eq!(
            replayed_activity(&history, "send"),
            ReplayedActivity::Pending(open)
        );
    }

    #[test]
    fn a_settled_name_replays_nothing() {
        let done = ActivityExecId::new();
        let history = [scheduled(done, "send"), completed(done)];
        assert_eq!(
            replayed_activity(&history, "send"),
            ReplayedActivity::Settled
        );
        assert_eq!(replayed_activity(&[], "send"), ReplayedActivity::Settled);
    }

    #[test]
    fn two_pending_activities_of_the_name_are_ambiguous() {
        let history = [
            scheduled(ActivityExecId::new(), "send"),
            scheduled(ActivityExecId::new(), "send"),
        ];
        assert_eq!(
            replayed_activity(&history, "send"),
            ReplayedActivity::Ambiguous
        );
    }

    fn closed(activity_id: Option<ActivityExecId>, name: &str) -> ClosedActivityTask {
        ClosedActivityTask {
            task_id: uuid::Uuid::new_v4(),
            activity_id,
            activity_name: name.to_owned(),
        }
    }

    #[test]
    fn a_plan_brings_back_the_pending_siblings_only() {
        let [poison, open, done] = [(); 3].map(|()| ActivityExecId::new());
        let history = [
            scheduled(poison, "poison"),
            scheduled(open, "open"),
            scheduled(done, "done"),
            completed(done),
        ];
        let rows = [
            closed(Some(done), "done"),
            closed(Some(open), "open"),
            closed(Some(poison), "poison"),
        ];

        let plan = redrive_plan(&history, Some((rows[2].task_id, "poison")), &rows);
        assert_eq!(plan.activity, ReplayedActivity::Pending(poison));
        assert_eq!(plan.siblings, [rows[1].task_id]);

        // The dead letter of a workflow task brings back each pending one.
        let plan = redrive_plan(&history, None, &rows);
        assert_eq!(plan.siblings, [rows[1].task_id, rows[2].task_id]);
    }

    #[test]
    fn a_plan_never_brings_back_an_older_row_of_the_letter() {
        let poison = ActivityExecId::new();
        let history = [scheduled(poison, "poison")];
        // The first quarantine closed the row with the id. Its redrive wrote
        // the row without one, and the second quarantine closed that row.
        let rows = [closed(None, "poison"), closed(Some(poison), "poison")];
        let plan = redrive_plan(&history, Some((rows[0].task_id, "poison")), &rows);
        assert_eq!(plan.activity, ReplayedActivity::Pending(poison));
        assert_eq!(plan.siblings, Vec::<uuid::Uuid>::new());
    }

    #[test]
    fn a_recorded_id_tells_two_activities_of_one_name_apart() {
        let (first, second) = (ActivityExecId::new(), ActivityExecId::new());
        let mut history = vec![scheduled(first, "send"), scheduled(second, "send")];
        let rows = [closed(Some(first), "send"), closed(Some(second), "send")];
        let letter = Some((rows[0].task_id, "send"));

        let plan = redrive_plan(&history, letter, &rows);
        assert_eq!(plan.activity, ReplayedActivity::Pending(first));
        assert_eq!(plan.siblings, [rows[1].task_id]);

        // A settled activity does not become the other one of its name.
        history.push(completed(first));
        let plan = redrive_plan(&history, letter, &rows);
        assert_eq!(plan.recorded, Some(first));
        assert_eq!(plan.activity, ReplayedActivity::Settled);
        assert_eq!(plan.siblings, [rows[1].task_id]);
    }

    #[test]
    fn a_row_with_no_id_comes_back_once_and_only_for_an_uncovered_activity() {
        let (poison, sibling) = (ActivityExecId::new(), ActivityExecId::new());
        let history = [scheduled(poison, "poison"), scheduled(sibling, "sibling")];
        let rows = [
            closed(None, "sibling"),
            closed(None, "sibling"),
            closed(Some(poison), "poison"),
        ];
        let letter = Some((rows[2].task_id, "poison"));
        let plan = redrive_plan(&history, letter, &rows);
        assert_eq!(plan.siblings, [rows[0].task_id]);

        // The row that has the id wins.
        let rows = [
            rows[0].clone(),
            closed(Some(sibling), "sibling"),
            rows[2].clone(),
        ];
        let plan = redrive_plan(&history, letter, &rows);
        assert_eq!(plan.siblings, [rows[1].task_id]);
    }

    #[test]
    fn only_the_failure_of_the_letter_itself_is_a_quarantine() {
        let poison = ActivityExecId::new();
        let mut history = vec![
            scheduled(poison, "poison"),
            WorkflowEvent::workflow_failed("crashed".to_owned()),
        ];
        let letter = Some((uuid::Uuid::new_v4(), "poison"));
        let plan = redrive_plan(&history, letter, &[]);
        assert!(is_activity_quarantine(&history, &plan, "crashed"));
        assert!(!is_activity_quarantine(&history, &plan, "other"));

        // A settled activity did not end the run by a quarantine.
        history.insert(1, completed(poison));
        let plan = redrive_plan(&history, letter, &[]);
        assert!(!is_activity_quarantine(&history, &plan, "crashed"));
        // Neither did a workflow dead letter.
        let plan = redrive_plan(&history, None, &[]);
        assert!(!is_activity_quarantine(&history, &plan, "crashed"));
    }
}
