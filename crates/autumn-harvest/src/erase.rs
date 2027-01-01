//! Targeted PII erasure for completed workflow executions (issue #495).
//!
//! ## Design
//!
//! This module implements **sanctioned in-place mutation exception #2** of
//! `harvest_events.event_data` rows. There are exactly two such writers. One is
//! this module. The other is codec key re-encryption (`crate::codec_rotation`,
//! issue #948, exception #3). The "Engine Invariants" section of `AGENTS.md`
//! lists both with their scope guarantees. This comment once also named the
//! heartbeat checkpoint. That checkpoint mutates `harvest_task_queue`, not the
//! event log; see that section. Payload-bearing fields inside each event's
//! `data` object are replaced with a tombstone marker. The append-only event
//! log structure stays completely intact: variant `type`, event IDs,
//! timestamps, sequence.
//!
//! Erasure always **wins** a race with the re-encryption sweep. That sweep
//! writes with a compare-and-swap on the row's previous bytes. A tombstone
//! committed between its read and its write makes its update match zero rows.
//! So the sweep cannot resurrect the ciphertext this module just destroyed.
//!
//! Erasure is **terminal-only**: the gate rejects any execution that is not
//! in a finished state (`COMPLETED`, `FAILED`, `CANCELLED`, `TIMED_OUT`,
//! `CONTINUED_AS_NEW`, `TERMINATED`). This protects replay determinism — a
//! resumable history must remain replayable.
//!
//! Erasure is **irreversible**. Once payload fields are tombstoned the
//! original values cannot be recovered unless the operator independently
//! maintains a backup.
//!
//! Erasure is **idempotent**: re-running against an already-erased execution
//! reports zero newly-scrubbed events without returning an error.
//!
//! ## Scope
//!
//! A single call to [`erase_workflow_payloads`] tombstones:
//! - All payload-bearing fields in `harvest_events.event_data` for the target
//!   execution (and, recursively, all terminal child executions on the same
//!   shard).
//! - The target execution row's own `input`, `output`, `memo`,
//!   `search_attrs`, and `context_headers` columns.
//! - All `harvest_signals.payload` rows associated with the execution.
//! - All `harvest_completion_deliveries.payload` rows associated with the
//!   execution (issue #605). The frozen `CompletionEnvelope` JSON is
//!   tombstoned in place. Delivery scheduling (`state`/`attempt`/
//!   `next_attempt_at`) is untouched. So a still-pending, in-flight, or
//!   later-redriven delivery posts the tombstone marker, not the erased
//!   result/error.
//! - All `harvest_dead_letters.input` rows for the execution, of every
//!   `task_type`. A completion delivery that exhausted its retries writes a
//!   second, independent copy of the frozen envelope here (issue #605). A
//!   workflow or activity task that failed for good copies its input here.
//!   A history cap writes such a row in the transaction that fails the run.
//!   The row keeps its error text, its attempts and its triage tags.
//! - The `harvest_entity_state.snapshot` row that the execution wrote last
//!   (issue #2259). It copies the payload of an entity snapshot event.
//! - The `input`, `heartbeat_details` and `output` of each
//!   `harvest_task_queue` row of the execution and of each erased child. A
//!   NULL checkpoint or output stays NULL. The terminal-task sweep deletes
//!   these rows later, and never when that sweep is off.
//! - Each `harvest_completion_trigger_outbox` row of the execution. A full
//!   quota at a trigger target keeps such a waiting start, with a copy of the
//!   source output. The row is deleted, not tombstoned, so the target never
//!   starts. Its fires row records `source_erased`. The next bullet covers
//!   a target that started before the erasure.
//! - Each completion-trigger target that the execution started. A fires row
//!   with a NULL outcome names the target type and shard, and the target
//!   key is `completion-trigger-{trigger}-{source}`. A `source_erased` fire
//!   can name a target too, from a relay that failed after its target
//!   commit. So the cascade probes both. A fire from before the target
//!   columns takes the type of its trigger row. Each run of that key in
//!   the tenant of the source takes the gates and the cascade of a child.
//!   A source with no run row keeps no tenant. With no run of the key
//!   linked to it, a failure names the key, and no run of it changes.
//!   A target that fired a trigger of its own is a source too, so the
//!   cascade follows a chain. The `visited` set stops a cycle. A target on
//!   another shard is erased there through the sharded pool. The erasure
//!   locks the node row, its outbox rows, each child row and then each
//!   target row. That order cannot close a lock cycle.
//! - The write ledger digest key of the execution (issue #3075). It is
//!   destroyed, not tombstoned, and a marker row with no key material stays.
//!   Each `harvest_write_ledger` row stays as it is, so the keyed chain still
//!   verifies. The live store and the root cannot recompute an old digest
//!   after that. A backup, a WAL archive or a dead tuple from before the
//!   erasure keeps the sealed key until it expires (docs/audit-export.md).
//!
//! Non-terminal child executions are skipped and reported in
//! [`EraseOutcome::skipped_children`]; they must be erased separately once
//! they reach a terminal state. A trigger target that is not terminal, or
//! held, is reported in [`EraseOutcome::skipped_trigger_targets`] in the
//! same way. A trigger target whose erasure fails rolls back to its own
//! savepoint. Its failure joins [`EraseOutcome::failures`], and the source
//! erasure still succeeds.

use serde_json::{Value, json};

/// The JSON key inserted when a payload field is tombstoned.
///
/// Downstream code (exporters, UI) can detect erased fields by checking for
/// this key rather than treating the field as absent.
pub const ERASURE_TOMBSTONE_KEY: &str = "_harvest_erased";

/// Payload-bearing field names inside an event's `data` object.
///
/// These are the same keys used by [`crate::payload_codec`] and
/// [`crate::history_export`] so all three subsystems agree on what is
/// considered a payload field. [`tombstone_payload_fields`] tombstones
/// each of them. A store that seals a copy of an event seals the same keys.
pub const PAYLOAD_FIELDS: &[&str] = &[
    "input",
    "output",
    "payload",
    "details",
    "value",
    "last_completion_result",
];

/// Returns the canonical tombstone value: `{"_harvest_erased": true}`.
#[must_use]
pub fn erasure_tombstone() -> Value {
    json!({ ERASURE_TOMBSTONE_KEY: true })
}

/// Returns `true` if `value` is exactly the erasure tombstone
/// `{"_harvest_erased": true}` — the FIELD-AGNOSTIC predicate (issue #495).
///
/// [`erase_workflow_payloads`] writes this same canonical value into the
/// execution row's `input`, `memo`, and `search_attrs` columns. It also writes
/// it into every payload-bearing event field. So a consumer that must not
/// PROPAGATE an erased value can test it with this, whatever its column.
/// [`execution_input_is_erased`] is the `input`-specific spelling used by the
/// O(1) erased-row check; prefer this one for any other column.
///
/// Note `context_headers` is `NULL`ed rather than tombstoned by the row scrub,
/// so it never needs this test.
#[must_use]
pub fn is_erasure_tombstone(value: &Value) -> bool {
    is_tombstone(value)
}

/// Returns `true` if `value` is already the erasure tombstone.
fn is_tombstone(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(|m| m.len() == 1 && m.get(ERASURE_TOMBSTONE_KEY) == Some(&Value::Bool(true)))
}

/// Tombstone every payload-bearing field inside a serialised event value.
///
/// `event_value` must be the adjacently-tagged form stored in
/// `harvest_events.event_data`: `{"type": "...", "data": {...}}`.
///
/// Returns the number of **newly** tombstoned fields (0 on an already-erased
/// event, which makes the operation idempotent).
///
/// The `type` key and all structural fields outside of the known payload
/// allowlist are left untouched.
#[must_use]
pub fn tombstone_payload_fields(event_value: &mut Value) -> usize {
    let Some(data) = event_value.get_mut("data") else {
        return 0;
    };
    let Some(data_obj) = data.as_object_mut() else {
        return 0;
    };
    let tombstone = erasure_tombstone();
    let mut count = 0usize;
    for key in PAYLOAD_FIELDS {
        if let Some(field) = data_obj.get_mut(*key)
            && !is_tombstone(field)
        {
            *field = tombstone.clone();
            count += 1;
        }
    }
    count
}

/// The canonical set of recognised terminal execution states.
///
/// This is the single source of truth for terminal-state classification across
/// the engine. [`is_terminal_state`] is `TERMINAL_STATES.contains(&state)`. A
/// consumer that needs the literal list for a SQL filter references this
/// constant and does not re-declare the states. An example is
/// `execution::resolve_execution_id_by_workflow_id` (issue #805). So the two
/// can never drift. Raw SQL templates render a list from it with
/// `render_states`.
pub const TERMINAL_STATES: &[&str] = &[
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMED_OUT",
    "CONTINUED_AS_NEW",
    "TERMINATED",
    // Issue #964: the sealed source of a shard migration. It is terminal-shaped
    // in exactly the sense this list means: nothing more happens to it on THIS
    // shard. That lets an erasure reach the copy the migration left behind.
    // Without it, the source's plaintext payloads are permanently unreachable.
    // An erasure routed by ExecutionId follows the forwarding pointer to the
    // target and tombstones that. It reports success while the source keeps
    // every byte.
    //
    // Terminal for CLASSIFICATION is not the same as purgeable. The candidate
    // queries of the retention janitor enumerate their own state list without
    // `MIGRATED`. A hard delete of a sealed row would destroy the forwarding
    // pointer that every pre-migration id resolves through.
    "MIGRATED",
];

/// Returns `true` when `state` is one of the recognised terminal execution
/// states.
///
/// These are the states for which payload erasure is permitted. The set is
/// [`TERMINAL_STATES`], the single source of truth for terminal classification.
#[must_use]
pub fn is_terminal_state(state: &str) -> bool {
    TERMINAL_STATES.contains(&state)
}

/// The terminal states except the `MIGRATED` seal (issue #964).
///
/// Retention purge lists and the reporting queries use this set. A `MIGRATED` seal
/// is not purgeable, and the reporting queries still count it as active.
/// A unit test keeps this list equal to [`TERMINAL_STATES`] minus `MIGRATED`.
#[cfg(any(feature = "db", test))]
pub(crate) const TERMINAL_STATES_WITHOUT_MIGRATED: &[&str] = &[
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMED_OUT",
    "CONTINUED_AS_NEW",
    "TERMINATED",
];

/// Placeholder that [`render_states`] replaces in a SQL template.
#[cfg(any(feature = "db", test))]
pub(crate) const STATES_PLACEHOLDER: &str = "{states}";

/// Renders `states` as a SQL literal list, for example `'A', 'B'`.
///
/// State names are code constants, never user input, so no escaping is needed.
#[cfg(any(feature = "db", test))]
#[must_use]
pub(crate) fn sql_literal_list(states: &[&str]) -> String {
    debug_assert!(states.iter().all(|state| !state.contains('\'')));
    states
        .iter()
        .map(|state| format!("'{state}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Replaces every [`STATES_PLACEHOLDER`] in `template` with the literal list of `states`.
///
/// Raw SQL derives its state lists here, so the lists cannot drift from the constants.
#[cfg(any(feature = "db", test))]
#[must_use]
pub(crate) fn render_states(template: &str, states: &[&str]) -> String {
    debug_assert!(
        template.contains(STATES_PLACEHOLDER),
        "template has no placeholder"
    );
    template.replace(STATES_PLACEHOLDER, &sql_literal_list(states))
}

/// Returns `true` if a workflow execution row's payload has been PII-erased
/// (issue #495), from an O(1) check of its already-loaded `input` column.
///
/// A PII-erased terminal history still replays *structurally*: event types,
/// order, and IDs are untouched. So a post-mortem query (issue #612) would
/// drive it to completion and compute against `{"_harvest_erased": true}`
/// payloads. That answer is subtly wrong. Callers that serve queries on
/// terminal executions use this to reject such histories explicitly. They do
/// not return misleading state.
///
/// This is authoritative and O(1). [`erase_workflow_payloads`] **always**
/// tombstones the execution row's own `input` column. It is the first column
/// set in the row-scrub `UPDATE`. So a test of `input` alone is sufficient. It
/// is far cheaper than a re-serialise and tree-walk of the entire event
/// history on every terminal query (the 10k-events-under-200ms budget).
///
/// `_harvest_erased` is a **reserved payload key**. A workflow whose real input
/// is literally `{"_harvest_erased": true}` looks like an erased row here. So
/// authors must not use that key as a top-level input shape.
#[must_use]
pub fn execution_input_is_erased(input: &Value) -> bool {
    is_tombstone(input)
}

// ── Gate ──────────────────────────────────────────────────────────────────────

/// The state and the legal hold of one run, as an erasure reads them.
///
/// Each backend reads these columns inside its erase transaction. This type
/// then makes the gate decision, so the backends give the same refusal text
/// and the same skip reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EraseGate {
    /// The state of the run.
    pub state: String,
    /// When the legal hold was placed. `None` = no hold.
    pub legal_hold_set_at: Option<jiff::Timestamp>,
    /// When the legal hold expires. `None` = no expiry.
    pub legal_hold_until: Option<jiff::Timestamp>,
    /// The recorded reason of the hold.
    pub legal_hold_reason: Option<String>,
}

impl EraseGate {
    /// The refusal text of an erasure that targets this run, or `None` when
    /// the erasure can go on.
    ///
    /// A run that is not terminal is refused first. A run under a hold that
    /// is active at `now` is refused next. The text is the text of the
    /// `Config` error, which the API answers with `409`.
    #[must_use]
    pub fn refusal(
        &self,
        exec_id: &impl std::fmt::Display,
        now: jiff::Timestamp,
    ) -> Option<String> {
        let state = &self.state;
        if !is_terminal_state(state) {
            return Some(format!(
                "workflow execution {exec_id} is not in a terminal state \
                 (current state: {state}); payload erasure is only permitted \
                 for terminal executions"
            ));
        }
        self.hold_reason(now).map(|reason| {
            format!(
                "workflow execution {exec_id} is under legal hold \
                 (reason: {reason}); payload erasure rejected until the hold \
                 is released"
            )
        })
    }

    /// The skip of this run as a child of a cascade, or `None` when the
    /// cascade erases it.
    ///
    /// A child that is not terminal is a skip with no reason. A child under
    /// an active hold is a skip that names the hold, not a failure.
    #[must_use]
    pub fn child_skip(
        &self,
        exec_id: &impl std::fmt::Display,
        now: jiff::Timestamp,
    ) -> Option<SkippedChild> {
        let reason = if is_terminal_state(&self.state) {
            Some(format!("legal hold ({})", self.hold_reason(now)?))
        } else {
            None
        };
        Some(SkippedChild {
            execution_id: exec_id.to_string(),
            state: self.state.clone(),
            reason,
        })
    }

    /// The reason of a hold that is active at `now`. A hold with no
    /// recorded reason reads `no reason recorded`.
    fn hold_reason(&self, now: jiff::Timestamp) -> Option<&str> {
        crate::retention::legal_hold_active(self.legal_hold_set_at, self.legal_hold_until, now)
            .then(|| {
                self.legal_hold_reason
                    .as_deref()
                    .unwrap_or("no reason recorded")
            })
    }
}

// ── Outcome types ─────────────────────────────────────────────────────────────

/// A child execution skipped during cascade erasure.
///
/// Either it is not yet terminal, or it is under an active legal hold (issue
/// #747). The parent and other children still erase normally.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SkippedChild {
    /// Execution ID of the skipped child.
    pub execution_id: String,
    /// Current state of the skipped child.
    pub state: String,
    /// Why the child was skipped, when more specific than "not yet terminal" —
    /// e.g. an active legal hold (issue #747). `None` for the ordinary
    /// non-terminal skip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A single failure encountered while erasing a child execution.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct EraseFailure {
    /// Execution ID for which the erasure attempt failed.
    pub execution_id: String,
    /// Human-readable description of the failure.
    pub reason: String,
}

/// Result of a single [`erase_workflow_payloads`] call.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct EraseOutcome {
    /// The execution whose payloads were erased.
    pub execution_id: String,
    /// Number of event rows whose `event_data` was updated.
    pub events_scrubbed: usize,
    /// Total number of individual payload fields tombstoned across all events.
    pub fields_tombstoned: usize,
    /// Whether the execution row's own payload columns were scrubbed.
    pub execution_row_scrubbed: bool,
    /// Whether a matching `harvest_execution_summaries` row (issue #752) had
    /// its captured `result` and `search_attrs` tombstoned. `true` even when
    /// the original execution row was already retention-deleted and only the
    /// summary remained (a summary-only erase). The summary's `error` column is
    /// deliberately left intact, consistent with the #495 stance of keeping
    /// operational error text.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub summary_scrubbed: bool,
    /// Number of `harvest_signals` rows whose `payload` was tombstoned.
    pub signals_scrubbed: usize,
    /// Number of durable workflow log rows (issue #790) DELETED for this
    /// execution. Unlike every other surface here, these are removed outright,
    /// not tombstoned. A log line is a single free-form author string with no
    /// field structure to preserve. So a tombstone carries no information that
    /// a plain absence does not. Logs are observational and never replayed, so
    /// their deletion cannot affect determinism.
    #[serde(default)]
    pub logs_deleted: usize,
    /// Number of durable stream chunks (issue #1974) deleted for this
    /// execution. Chunks are free-form author output, so erasure deletes them
    /// like log rows. Replay never reads them.
    #[serde(default)]
    pub stream_chunks_deleted: usize,
    /// Number of agent cost ledger rows (issue #1996) deleted for this
    /// execution (issue #2267). A row holds the model id and the counts of
    /// one LLM call. The spend of an erased run leaves the LLM budget sums.
    #[serde(default)]
    pub ledger_rows_deleted: usize,
    /// Number of `harvest_entity_state` rows (issue #2259) whose `snapshot`
    /// was tombstoned. A row belongs to the run that wrote it last, so an
    /// erase of an older run of a live entity scrubs none.
    #[serde(default)]
    pub entity_states_scrubbed: usize,
    /// Number of `harvest_completion_deliveries` rows (issue #605) whose
    /// frozen `payload` envelope was tombstoned. The delivery row itself
    /// (state, retry schedule) is left untouched. A still-pending, in-flight,
    /// or redriven delivery now posts the tombstone marker, not the workflow's
    /// erased result/error.
    pub completion_deliveries_scrubbed: usize,
    /// Number of `harvest_dead_letters` rows of the execution whose `input`
    /// was tombstoned, of every `task_type`. A `CALLBACK` row (issue #605)
    /// holds a second, independent copy of the frozen `CompletionEnvelope`.
    /// A workflow or activity row holds a copy of the task input. Without
    /// this scrub, the same PII stays in the DLQ until retention or redrive.
    pub dead_letters_scrubbed: usize,
    /// Number of waiting completion-trigger starts of the run that the
    /// erasure deleted from `harvest_completion_trigger_outbox`. A full quota
    /// at the target keeps such a start, with a copy of the source output.
    /// The target of a deleted start never starts, and its fires row records
    /// `source_erased`. A target that started before the erasure is in
    /// [`Self::trigger_targets`] or [`Self::skipped_trigger_targets`].
    #[serde(default)]
    pub trigger_outbox_rows_deleted: usize,
    /// Outcomes for terminal child executions that were recursively erased.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<Self>,
    /// Child executions that were skipped because they are not yet terminal.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_children: Vec<SkippedChild>,
    /// Per-child failures (partial-failure reporting: the target itself
    /// succeeded but one or more children could not be erased).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<EraseFailure>,
    /// The completion-trigger targets of this run that the cascade erased.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trigger_targets: Vec<ErasedTriggerTarget>,
    /// The completion-trigger targets of this run that the cascade skipped.
    /// A target is skipped when it is not terminal or under an active hold.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_trigger_targets: Vec<SkippedTriggerTarget>,
    /// Erase outcomes for the **sealed source copies** a shard rebalance
    /// (issue #964) left behind on shards that previously hosted this run.
    ///
    /// A rebalance copies an execution to a new shard and seals the original.
    /// It does not delete the original. The original keeps its full event
    /// payloads until the source shard's own retention collects it. An erase of
    /// only the live residence would report success. Yet a complete, readable
    /// copy of the subject's data would stay on another database. Each entry
    /// here is the proof that one such copy was scrubbed too.
    ///
    /// Empty — and omitted from the JSON entirely — for every execution that has
    /// never been rebalanced, which is every execution on a single-shard
    /// deployment.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prior_residences: Vec<ErasedResidence>,
    /// Shards on this execution's residence chain that have been **retired**
    /// (issue #964), and so were not visited.
    ///
    /// A retired shard is decommissioned. Its pools are removed from every
    /// node, and its ids forward to a successor. This is reported, not
    /// silently skipped. It is the one case where the erasure is complete only
    /// if the decommission was done properly.
    /// `docs/runbooks/shard-decommission.md` requires that the retired shard's
    /// database is destroyed, or its payloads erased, before its pool is
    /// dropped. A declared forward is the operator's assertion that it was. A
    /// merely *unreachable* residence is a different thing entirely. It fails
    /// the whole call and does not appear here.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retired_residences: Vec<i32>,
}

/// One completion-trigger target that the cascade erased.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ErasedTriggerTarget {
    /// The trigger that started the target.
    pub trigger_id: String,
    /// What the erasure of the target run found and tombstoned.
    pub outcome: EraseOutcome,
}

/// One completion-trigger target that the cascade skipped. The target is
/// not terminal, or it is under an active legal hold.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SkippedTriggerTarget {
    /// The trigger that started the target.
    pub trigger_id: String,
    /// Execution ID of the skipped target.
    pub execution_id: String,
    /// Current state of the skipped target.
    pub state: String,
    /// Why the target was skipped, when more specific than "not yet
    /// terminal". `None` for the ordinary non-terminal skip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// One previously-hosting shard's contribution to a cross-residence erase
/// (issue #964).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ErasedResidence {
    /// The shard whose sealed source copy was scrubbed.
    pub shard_id: i32,
    /// What the erase found and tombstoned there.
    pub outcome: EraseOutcome,
}

// ── Trigger targets ───────────────────────────────────────────────────────────

/// One started fire of an erased run, as its fires row records it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StartedFire {
    /// The trigger that fired.
    pub trigger_id: uuid::Uuid,
    /// The type of the target run.
    pub target_workflow_name: String,
    /// The shard of the target run at fire time.
    pub target_shard: Option<i32>,
}

impl StartedFire {
    /// The fire of `trigger_id` of `source`, or the failure of a fire that
    /// names no target type.
    ///
    /// A fires row from before the target columns has no target type. Each
    /// backend then reads the type of the trigger row. With no trigger row,
    /// no target can be found, so the fire is a failure that names the key.
    ///
    /// # Errors
    ///
    /// Returns that failure when `target_workflow_name` is `None`.
    pub fn named(
        source: crate::types::ExecutionId,
        trigger_id: uuid::Uuid,
        target_shard: Option<i32>,
        target_workflow_name: Option<String>,
    ) -> Result<Self, EraseFailure> {
        let Some(target_workflow_name) = target_workflow_name else {
            let key = crate::completion_trigger::target_workflow_id(trigger_id, source);
            return Err(EraseFailure {
                execution_id: source.to_string(),
                reason: format!(
                    "trigger {trigger_id} started '{key}', but no fires row or trigger row \
                     names its type. Its payloads were not erased. Erase each run of that \
                     key directly"
                ),
            });
        };
        Ok(Self {
            trigger_id,
            target_workflow_name,
            target_shard,
        })
    }
}

/// One run of a target key, as an erasure reads it.
#[derive(Debug, Clone)]
pub struct KeyRun {
    /// The id of the run.
    pub execution_id: uuid::Uuid,
    /// The tenant of the run.
    pub tenant: Option<String>,
    /// The stored start source of the run.
    pub start_source: Option<String>,
    /// The stored start source reference of the run.
    pub start_source_ref: Option<String>,
}

/// The tenant that a trigger target cascade keeps to.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TargetTenant {
    /// The source run row gives the tenant.
    Known(Option<String>),
    /// The source run row is gone, so a linked target run gives the tenant.
    Unknown,
}

impl TargetTenant {
    /// The tenant scope of the cascade over `runs`, or `None` when no run
    /// can be kept.
    ///
    /// A known tenant is the scope. An unknown tenant takes the tenant of
    /// the run that names `source` as its start. With no such run, no run of
    /// the key is in scope.
    #[must_use]
    pub fn scope<'a>(
        &'a self,
        source: crate::types::ExecutionId,
        runs: &'a [KeyRun],
    ) -> Option<Option<&'a str>> {
        match self {
            Self::Known(tenant) => Some(tenant.as_deref()),
            Self::Unknown => runs
                .iter()
                .find(|run| run.is_linked_to(source))
                .map(|run| run.tenant.as_deref()),
        }
    }

    /// This tenant with the scope over `runs` made explicit.
    ///
    /// A store that hands a target key to another file uses it. That file
    /// cannot read the source row, so it gets the tenant that this file
    /// resolved. With no linked run, the tenant stays unknown.
    #[must_use]
    pub fn resolved(&self, source: crate::types::ExecutionId, runs: &[KeyRun]) -> Self {
        self.scope(source, runs)
            .map_or(Self::Unknown, |scope| Self::Known(scope.map(str::to_owned)))
    }
}

/// One target key of a started fire, with the tenant scope of the
/// cascade. Both backends erase the runs of a key through it.
#[derive(Debug, Clone)]
pub struct TargetKey<'a> {
    /// The source run of the fire.
    pub source: crate::types::ExecutionId,
    /// The fire, as its fires row records it.
    pub fire: &'a StartedFire,
    /// The business id of the target run.
    pub workflow_id: String,
    /// The tenant that the cascade keeps to.
    pub tenant: &'a TargetTenant,
}

impl<'a> TargetKey<'a> {
    /// The target key that `fire` of `source` started.
    #[must_use]
    pub fn new(
        source: crate::types::ExecutionId,
        fire: &'a StartedFire,
        tenant: &'a TargetTenant,
    ) -> Self {
        Self {
            source,
            fire,
            workflow_id: crate::completion_trigger::target_workflow_id(fire.trigger_id, source),
            tenant,
        }
    }

    /// The type of the target run.
    #[must_use]
    pub fn workflow_name(&self) -> &str {
        &self.fire.target_workflow_name
    }

    /// The ids of the runs of this key that the cascade erases. See
    /// [`trigger_target_candidates`].
    #[must_use]
    pub fn candidates(&self, runs: &[KeyRun], summaries: &[uuid::Uuid]) -> Vec<uuid::Uuid> {
        trigger_target_candidates(self.source, self.tenant, runs, summaries)
    }

    /// The failure of this key when it has runs but no tenant scope.
    ///
    /// A source with no run row keeps no tenant. A run of the key that
    /// names the source as its start then gives the scope. With no such
    /// run, the cascade erases no run of the key. A continue-as-new
    /// successor names its predecessor, so it never gives the scope. The
    /// failure names the key and no run, so it names no run of another
    /// tenant.
    #[must_use]
    pub fn unscoped(&self, runs: &[KeyRun]) -> Option<EraseFailure> {
        if runs.is_empty() || self.tenant.scope(self.source, runs).is_some() {
            return None;
        }
        Some(EraseFailure {
            execution_id: self.source.to_string(),
            reason: format!(
                "trigger {} started {} '{}', but the erased source keeps no tenant and no \
                 run of that key names it as its start. The runs of that key were not \
                 erased. Erase each one directly",
                self.fire.trigger_id, self.fire.target_workflow_name, self.workflow_id
            ),
        })
    }

    /// The failure of this key when `why` keeps the target on `shard` out
    /// of reach. See [`unreached_target_failure`].
    #[must_use]
    pub fn unreached(&self, shard: i32, why: &str) -> EraseFailure {
        unreached_target_failure(&self.source, self.fire, &self.workflow_id, shard, why)
    }
}

impl KeyRun {
    /// `true` when a completion trigger started this run from `source`.
    #[must_use]
    pub fn is_linked_to(&self, source: crate::types::ExecutionId) -> bool {
        self.start_source.as_deref() == Some(crate::types::StartSource::CompletionTrigger.as_str())
            && self.start_source_ref.as_deref() == Some(source.to_string().as_str())
    }
}

/// The ids of the runs of a target key that the cascade erases.
///
/// This is the tenant rule of the cascade. A run is kept only when its
/// tenant is the scope of [`TargetTenant::scope`]. A run of another tenant
/// is never returned, so the answer never names it.
///
/// A summary keeps no tenant, so each summary id of the key is kept. The
/// key holds the source id and the trigger id, and another tenant never
/// sees that source id. The order is the order of `runs`, then the order
/// of `summaries`. A summary id that is also a run id is kept once.
#[must_use]
pub fn trigger_target_candidates(
    source: crate::types::ExecutionId,
    tenant: &TargetTenant,
    runs: &[KeyRun],
    summaries: &[uuid::Uuid],
) -> Vec<uuid::Uuid> {
    let scope = tenant.scope(source, runs);
    let mut ids: Vec<uuid::Uuid> = runs
        .iter()
        .filter(|run| scope.is_some() && Some(run.tenant.as_deref()) == scope)
        .map(|run| run.execution_id)
        .collect();
    for id in summaries {
        if !ids.contains(id) {
            ids.push(*id);
        }
    }
    ids
}

/// The shard of a fire target when it is not the shard `own`.
///
/// A store with no shard identity starts each target in itself, so it
/// gives `None` for `own`. A fires row with no recorded shard gives `None`
/// too. The local pass of the cascade covers both cases.
#[must_use]
pub const fn target_shard_elsewhere(own: Option<i32>, fire: &StartedFire) -> Option<i32> {
    match (own, fire.target_shard) {
        (Some(own), Some(target)) if target != own => Some(target),
        _ => None,
    }
}

/// The event types that start a child, in the history of its parent.
///
/// Each one names its child in `data.child_id`. An erasure tombstones the
/// payload fields of an event, and the id is not one. So a later erasure
/// still reads each child from an erased history.
pub const CHILD_START_EVENT_TYPES: [&str; 2] =
    ["ChildWorkflowStarted", "ChildWorkflowSpawnedDetached"];

/// The reason of the failure of a child on another shard when the erasure
/// has no sharded pool.
const NO_POOL: &str = "this erase call was given no ShardedDbPool to reach it, so it could not \
     be scrubbed — retry through erase_workflow_payloads_with_pool or \
     erase_workflow_payloads_all_residences";

/// The status of a relay row that waits for the creation of its child.
pub const RELAY_PENDING_START: &str = "PENDING_START";

/// The status of a relay row whose child its store holds.
pub const RELAY_STARTED: &str = "STARTED";

/// `true` when the relay copy of the spec of a child goes, after the store
/// of the child answered.
///
/// The relay row lives in the store of the parent, and its spec holds the
/// input of the child. The copy goes once the store of the child confirms
/// the erasure. It goes too when that store holds no run of a started
/// child. Retention purged that child, and no retry brings it back. A
/// child that waits for its start keeps the copy, because the relay still
/// needs that input. A skipped child keeps it, as its store keeps its
/// payloads.
#[must_use]
pub fn relay_spec_scrub(erased: bool, gone: bool, status: &str) -> bool {
    erased || (gone && status == RELAY_STARTED)
}

/// Tombstone the payload fields of the relay copy of the spec of a child.
///
/// An encoded spec is one opaque cell. Erasure needs no key, so the
/// tombstone replaces the whole cell. A plain spec keeps its shape. Its
/// input becomes the tombstone, and its context headers go.
pub fn tombstone_child_spec(spec: &mut Value) {
    if crate::payload_codec::is_codec_envelope(spec) {
        *spec = erasure_tombstone();
    } else if let Some(obj) = spec.as_object_mut() {
        if let Some(input) = obj.get_mut("input")
            && !is_tombstone(input)
        {
            *input = erasure_tombstone();
        }
        obj.insert("context_headers".to_string(), Value::Null);
    }
}

/// The parent that the store of a child records for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredParent {
    /// The store holds no row and no summary of the child.
    NoRow,
    /// The row or the summary of the child names this parent, or none.
    Row(Option<crate::types::ExecutionId>),
}

/// `true` when the cascade of `parent` may erase a child that its history
/// names, given the stored parent of that child.
///
/// A reset and a fork copy a prefix of the history of their source, with
/// the start event of each child. Such a child names the source as its
/// parent, so the copy must not erase it. A child with no row holds
/// nothing to erase, and its resolution decides the skip.
#[must_use]
pub fn named_child_belongs(stored: StoredParent, parent: crate::types::ExecutionId) -> bool {
    match stored {
        StoredParent::NoRow => true,
        StoredParent::Row(named) => named == Some(parent),
    }
}

/// A child of an erased run that another file or another shard holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RemoteChild {
    /// The child run.
    pub child: crate::types::ExecutionId,
    /// The shard or the slot of the store that holds the child.
    pub target_shard: i32,
    /// `true` when a relay row of the parent still waits to create the
    /// child. Its store then holds no run of it yet.
    pub pending_start: bool,
}

impl RemoteChild {
    /// The failure of this child when `why` keeps its store out of reach.
    /// Both backends use this text.
    #[must_use]
    pub fn unreached(&self, why: &str) -> EraseFailure {
        EraseFailure {
            execution_id: self.child.to_string(),
            reason: format!("child is on shard {}; {why}", self.target_shard),
        }
    }

    /// The failure of `child` on `target_shard` for an erasure with no
    /// sharded pool.
    #[must_use]
    pub fn unreached_without_pool(
        child: crate::types::ExecutionId,
        target_shard: i32,
    ) -> EraseFailure {
        Self {
            child,
            target_shard,
            pending_start: false,
        }
        .unreached(NO_POOL)
    }

    /// What the store of the child gave, as the outcome of the parent
    /// takes it.
    ///
    /// A child that its store does not hold, while the relay row waits to
    /// create it, is a skip. A retry of the erasure then reaches it. Any
    /// other child that its store does not hold is gone, as a purged child
    /// in the file of its parent is.
    #[must_use]
    pub fn resolve(&self, resolution: TargetResolution) -> ChildCascade {
        let mut cascade = ChildCascade::default();
        match resolution {
            TargetResolution::Erased(outcome) => cascade.children.push(*outcome),
            TargetResolution::Skipped(skip) => cascade.skipped.push(skip),
            TargetResolution::Gone if self.pending_start => cascade.skipped.push(SkippedChild {
                execution_id: self.child.to_string(),
                state: RELAY_PENDING_START.to_owned(),
                reason: Some(
                    "cross-shard child not yet visible on its target shard; retry this \
                     erasure once the relay creates it"
                        .to_owned(),
                ),
            }),
            TargetResolution::Gone => {}
        }
        cascade
    }
}

/// The children of a run that another file or another shard holds.
///
/// Two sources name them. `relay` holds the rows of the cross-shard relay,
/// as `(child, target_shard, pending_start)`. The relay deletes a row when
/// it delivers the result of the child. So `started` holds the children
/// that the history of the parent names, from [`CHILD_START_EVENT_TYPES`].
/// The history is append-only, so it is the durable link.
///
/// A child that `is_local` accepts is in the store of the parent, and the
/// local pass covers it. A started child whose id encodes `own` is local
/// too. Each child comes once, relay rows first.
#[must_use]
pub fn remote_children(
    relay: &[(crate::types::ExecutionId, i32, bool)],
    started: &[crate::types::ExecutionId],
    own: crate::types::ShardId,
    is_local: impl Fn(crate::types::ExecutionId) -> bool,
) -> Vec<RemoteChild> {
    let mut found: Vec<RemoteChild> = Vec::new();
    let relayed = relay
        .iter()
        .map(|&(child, target_shard, pending_start)| RemoteChild {
            child,
            target_shard,
            pending_start,
        });
    let named = started
        .iter()
        .filter(|child| child.shard() != own)
        .map(|&child| RemoteChild {
            child,
            target_shard: child.shard().as_i32(),
            pending_start: false,
        });
    for entry in relayed.chain(named) {
        if !is_local(entry.child) && !found.iter().any(|seen| seen.child == entry.child) {
            found.push(entry);
        }
    }
    found
}

/// The child part of the outcome of one node.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ChildCascade {
    /// The children that the cascade erased.
    pub children: Vec<EraseOutcome>,
    /// The children that the cascade skipped.
    pub skipped: Vec<SkippedChild>,
    /// The children that the cascade could not erase or reach.
    pub failures: Vec<EraseFailure>,
}

impl ChildCascade {
    /// `true` when the cascade erased, skipped and failed nothing.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.children.is_empty() && self.skipped.is_empty() && self.failures.is_empty()
    }

    /// Whether this cascade erased `child`, and whether the store of the
    /// child held nothing of it. [`relay_spec_scrub`] takes both answers.
    #[must_use]
    pub fn relay_answer(&self, child: &str) -> (bool, bool) {
        (
            self.children
                .iter()
                .any(|outcome| outcome.execution_id == child),
            self.is_empty(),
        )
    }

    /// Add the children, the skips and the failures to `outcome`.
    pub fn attach(self, outcome: &mut EraseOutcome) {
        outcome.children.extend(self.children);
        outcome.skipped_children.extend(self.skipped);
        outcome.failures.extend(self.failures);
    }
}

/// The failure of a trigger target that the erasure could not reach.
///
/// The failure names the source run, because the target id is not known
/// where the target is out of reach. Both backends use this text.
#[must_use]
pub fn unreached_target_failure(
    source: &impl std::fmt::Display,
    fire: &StartedFire,
    workflow_id: &str,
    shard: i32,
    why: &str,
) -> EraseFailure {
    EraseFailure {
        execution_id: source.to_string(),
        reason: format!(
            "trigger {} started {} '{workflow_id}' on shard {shard}: {why}. Its payloads \
             were not erased. Retry the erasure where that shard is reachable",
            fire.trigger_id, fire.target_workflow_name
        ),
    }
}

impl SkippedTriggerTarget {
    /// The skip of a trigger target, from the child skip of its gate.
    #[must_use]
    pub fn from_child(trigger_id: uuid::Uuid, skip: SkippedChild) -> Self {
        Self {
            trigger_id: trigger_id.to_string(),
            execution_id: skip.execution_id,
            state: skip.state,
            reason: skip.reason,
        }
    }
}

/// What the erasure of one target run gave.
#[derive(Debug)]
pub enum TargetResolution {
    /// The cascade erased the run. The outcome is boxed, because it is
    /// much larger than a skip.
    Erased(Box<EraseOutcome>),
    /// The gate skipped the run: it is not terminal, or it is held.
    Skipped(SkippedChild),
    /// The run and its summary are gone. Nothing is left to erase.
    Gone,
}

/// The trigger target part of the outcome of one node.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct TriggerTargetCascade {
    /// The targets that the cascade erased.
    pub erased: Vec<ErasedTriggerTarget>,
    /// The targets that the cascade skipped.
    pub skipped: Vec<SkippedTriggerTarget>,
    /// The targets that the cascade could not erase or reach.
    pub failures: Vec<EraseFailure>,
}

impl TriggerTargetCascade {
    /// Record what the erasure of the run `target` of `trigger_id` gave.
    ///
    /// An error is a failure of that target only.
    pub fn record(
        &mut self,
        trigger_id: uuid::Uuid,
        target: uuid::Uuid,
        result: Result<TargetResolution, String>,
    ) {
        match result {
            Ok(TargetResolution::Erased(outcome)) => self.erased.push(ErasedTriggerTarget {
                trigger_id: trigger_id.to_string(),
                outcome: *outcome,
            }),
            Ok(TargetResolution::Skipped(skip)) => self
                .skipped
                .push(SkippedTriggerTarget::from_child(trigger_id, skip)),
            Ok(TargetResolution::Gone) => {}
            Err(reason) => self.failures.push(EraseFailure {
                execution_id: target.to_string(),
                reason,
            }),
        }
    }

    /// Add the targets, the skips and the failures to `outcome`.
    pub fn attach(self, outcome: &mut EraseOutcome) {
        outcome.trigger_targets.extend(self.erased);
        outcome.skipped_trigger_targets.extend(self.skipped);
        outcome.failures.extend(self.failures);
    }

    /// Move the targets, the skips and the failures of `other` into this
    /// cascade.
    pub fn extend(&mut self, other: Self) {
        self.erased.extend(other.erased);
        self.skipped.extend(other.skipped);
        self.failures.extend(other.failures);
    }

    /// `true` when the cascade erased, skipped and failed nothing.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.erased.is_empty() && self.skipped.is_empty() && self.failures.is_empty()
    }
}

impl EraseOutcome {
    /// The node of this outcome tree whose execution id is `execution_id`.
    ///
    /// The search is depth first over this node, its children and its
    /// trigger targets. A store that reaches a target in another file uses
    /// it to add that result under the right source node.
    pub fn node_mut(&mut self, execution_id: &str) -> Option<&mut Self> {
        if self.execution_id == execution_id {
            return Some(self);
        }
        self.children
            .iter_mut()
            .chain(
                self.trigger_targets
                    .iter_mut()
                    .map(|target| &mut target.outcome),
            )
            .find_map(|node| node.node_mut(execution_id))
    }
}

// ── DB-gated core function ────────────────────────────────────────────────────

// The hooks live inline, so `erase` stays one flat module file.
#[cfg(feature = "db")]
mod hook {
    //! The erasure hooks (issue #3047).
    //!
    //! An embedder can hold a copy of a payload outside Harvest. The agent
    //! crate keeps a remote before-image in a third-party system, for example.
    //! Harvest erasure does not reach such a copy, so an erasure hook deletes
    //! it.
    //!
    //! - Each entry point of [`erase`](super) runs every registered hook once
    //!   for each execution node, before it tombstones that node. The hook
    //!   then still reads the payloads that name the copy.
    //! - The hook gets refs only: the connection of the erase transaction and
    //!   the execution id. It reads what it needs itself, inside that
    //!   transaction, so it reads the exact rows that the erasure scrubs.
    //! - A hook reports each copy that it could not delete as a failure text.
    //!   The erasure goes on, and each text joins
    //!   [`EraseOutcome::failures`](super::EraseOutcome::failures). So the
    //!   Harvest copies go, and the response names the copy that stays.
    //! - A hook error is a failure of the transaction, such as a failed read.
    //!   On the source node or a child node, the whole erasure then fails,
    //!   and no Harvest row changes. On a trigger target node, only that
    //!   target fails, because its savepoint rolls back. A hook may
    //!   already have deleted a remote copy for an earlier node. That delete is
    //!   outside the transaction, so it stays. A later compensation of that
    //!   token then finds no before-image, so a hook deletes only a copy that
    //!   it can lose. A retry of the erasure is still safe.
    //!
    //! The hooks are process-wide, because the entry points take a connection
    //! and no registry. A process that runs the erase route must register the
    //! hook. A hook that the process does not hold does not run.

    use std::fmt::Debug;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};

    use diesel_async::AsyncPgConnection;

    use crate::error::HarvestResult;
    use crate::types::ExecutionId;

    /// The future of one hook run: the failure texts of the copies that it
    /// could not delete.
    pub type HookFuture<'a> = Pin<Box<dyn Future<Output = HarvestResult<Vec<String>>> + Send + 'a>>;

    /// A step that runs before the erasure tombstones one execution node
    /// (issue #3047).
    pub trait ErasureHook: Send + Sync + Debug {
        /// Delete the copies outside Harvest that the payloads of `exec` name.
        ///
        /// `conn` is the connection of the erase transaction. The payloads are
        /// not yet tombstoned there. The hook must not write through it.
        ///
        /// Return one failure text for each copy that stays. A text holds no
        /// payload, only refs such as a locator that holds no secret.
        ///
        /// # Errors
        ///
        /// Returns an error when the hook cannot tell which copies exist, such
        /// as a failed read. The erasure then fails as a whole.
        fn before_scrub<'a>(
            &'a self,
            conn: &'a mut AsyncPgConnection,
            exec: ExecutionId,
        ) -> HookFuture<'a>;
    }

    /// The registered hooks, each with its id.
    static HOOKS: Mutex<Vec<(u64, Arc<dyn ErasureHook>)>> = Mutex::new(Vec::new());

    /// The id of the next registered hook.
    static NEXT_HOOK: AtomicU64 = AtomicU64::new(0);

    /// The registration of one hook. Dropping it removes the hook.
    ///
    /// Keep it for the life of the process with
    /// [`keep`](ErasureHookHandle::keep).
    #[derive(Debug)]
    #[must_use = "dropping the handle removes the hook"]
    pub struct ErasureHookHandle {
        id: u64,
    }

    impl ErasureHookHandle {
        /// Keep the hook for the life of the process.
        pub const fn keep(self) {
            std::mem::forget(self);
        }
    }

    impl Drop for ErasureHookHandle {
        fn drop(&mut self) {
            HOOKS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|(id, _)| *id != self.id);
        }
    }

    /// Register `hook` with each erasure entry point of this process (issue
    /// #3047).
    pub fn register_erasure_hook(hook: Arc<dyn ErasureHook>) -> ErasureHookHandle {
        let id = NEXT_HOOK.fetch_add(1, Ordering::Relaxed);
        HOOKS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((id, hook));
        ErasureHookHandle { id }
    }

    /// Run each registered hook for `exec`. Returns the failure texts of all
    /// of them.
    ///
    /// # Errors
    ///
    /// The first hook error.
    pub(super) async fn run_hooks(
        conn: &mut AsyncPgConnection,
        exec: ExecutionId,
    ) -> HarvestResult<Vec<String>> {
        let hooks: Vec<Arc<dyn ErasureHook>> = HOOKS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(_, hook)| Arc::clone(hook))
            .collect();
        let mut failures = Vec::new();
        for hook in hooks {
            failures.extend(hook.before_scrub(conn, exec).await?);
        }
        Ok(failures)
    }
}

#[cfg(feature = "db")]
pub use hook::{ErasureHook, ErasureHookHandle, HookFuture, register_erasure_hook};

#[cfg(feature = "db")]
mod db {
    use crate::schema::harvest_workflow_executions_ext;
    use crate::table_split::SetExt;
    use std::collections::HashSet;
    use std::future::Future;
    use std::pin::Pin;

    use diesel::ExpressionMethods;
    use diesel::OptionalExtension;
    use diesel::QueryDsl;
    use diesel_async::AsyncConnection;
    use diesel_async::AsyncPgConnection;
    use diesel_async::RunQueryDsl;
    use jiff::Timestamp;
    use uuid::Uuid;

    use crate::error::{HarvestError, HarvestResult, database_error};
    use crate::schema::{
        harvest_completion_deliveries, harvest_cross_shard_children, harvest_dead_letters,
        harvest_events, harvest_execution_summaries, harvest_signals, harvest_workflow_executions,
    };
    use crate::shard::ShardedDbPool;
    use crate::types::{ExecutionId, ShardId};

    use super::{
        CHILD_START_EVENT_TYPES, EraseFailure, EraseGate, EraseOutcome, ErasedResidence, KeyRun,
        RemoteChild, SkippedChild, StartedFire, StoredParent, TargetKey, TargetResolution,
        TargetTenant, TriggerTargetCascade, erasure_tombstone, named_child_belongs,
        relay_spec_scrub, remote_children, target_shard_elsewhere, tombstone_child_spec,
        tombstone_payload_fields,
    };

    type EraseFuture<'a> = Pin<Box<dyn Future<Output = HarvestResult<EraseOutcome>> + Send + 'a>>;
    type ResolveFuture<'a> =
        Pin<Box<dyn Future<Output = HarvestResult<TargetResolution>> + Send + 'a>>;

    /// Erase the payload contents of a completed workflow execution and its
    /// terminal children on the same shard, within a single transaction.
    ///
    /// Children placed on another shard (issue #956) are NOT reachable this
    /// way. This call has no [`ShardedDbPool`] to route to them. They are
    /// reported as [`EraseFailure`] rather than silently skipped. Use
    /// [`erase_workflow_payloads_with_pool`] or
    /// [`erase_workflow_payloads_all_residences`] to reach them.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NotFound`] when the execution does not exist (→ HTTP 404).
    /// - [`HarvestError::Config`] when the execution is not in a terminal state
    ///   (→ HTTP 409 via `conflict_from` in the API layer).
    /// - [`HarvestError::Database`] on any persistence failure.
    pub async fn erase_workflow_payloads(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        reason: &str,
    ) -> HarvestResult<EraseOutcome> {
        erase_workflow_payloads_with_pool(conn, exec_id, reason, None).await
    }

    /// Like [`erase_workflow_payloads`], but also cascades into children
    /// placed on another shard (issue #956). Routes each to its own target
    /// shard via `pool` (issue #1263 item 10).
    ///
    /// PII erasure is sanctioned exception #2 to `harvest_events` being
    /// append-only (see `AGENTS.md`). That exception is only meaningful if
    /// it actually reaches every payload it claims to. Before this, a
    /// cross-shard child's row lived entirely outside the query
    /// (`parent_id.eq`) this module used to find children. An erase request
    /// against a parent with a cross-shard child returned success. That
    /// happened while the child's input, output, history, and signals
    /// stayed unscrubbed on its own shard — a false success on a
    /// data-protection operation.
    ///
    /// `pool` is `None` on a single-shard deployment, or when the caller has
    /// no [`ShardedDbPool`] to hand. A cross-shard child is then reported
    /// through [`EraseFailure`] rather than silently skipped. An erase must
    /// never claim success while PII a caller could not reach still
    /// survives.
    ///
    /// Two follow-up gaps, closed by this pass. The outbox row's own
    /// `child_spec` copy of the child's input is a second, always-reachable
    /// PII residence on the parent's own shard. It is scrubbed only once
    /// the target-side gate confirms the child was actually erased. A
    /// `STARTED` child still running, or under an active legal hold, is
    /// correctly preserved there instead, and its outbox copy must stay
    /// untouched too. And a cross-shard child not yet visible on its
    /// target shard is reported as [`SkippedChild`] instead of passed over
    /// as a clean success.
    ///
    /// # How a cross-shard child is found
    ///
    /// Two sources name a cross-shard child on the shard of its parent. The
    /// `harvest_cross_shard_children` outbox row names it until the relay
    /// delivers its terminal, or applies its parent-close cascade. The relay
    /// then deletes the row. The history of the parent names the child too,
    /// in its `ChildWorkflowStarted` or `ChildWorkflowSpawnedDetached`
    /// event. The history is append-only, and the id encodes the shard of the
    /// child. So an erasure long after the delivery still routes to the
    /// child. A shard that the pool cannot reach is a failure that names the
    /// child.
    ///
    /// Three rules keep that route honest. The cascade compares a child with
    /// the shard that the row of the parent lives on now, which a rebalance
    /// can change. A child that only the history names must name the parent
    /// in its own row. A reset or a fork copies the start events of its
    /// source. And a sealed copy that a rebalance left forwards the
    /// cascade to the live copy, which answers the gate. A legacy child id
    /// that names no shard of the pool was never placed by the relay, so the
    /// cascade passes over it. Without a pool, the cascade reads the
    /// installed router and pool instead. A deployment of one shard places
    /// no child on another shard. A legacy id names no shard of the router.
    /// So the cascade passes over both. A process with no installed pool
    /// and no router knows neither, so each such child stays a failure.
    /// Each other child of another shard is a failure that names it.
    ///
    /// A purge removes the history of a parent. The purge keeps each child
    /// on another shard as a link of the summary, so the cascade still
    /// reaches a delivered child. A parent purged before the links existed
    /// has none. Erase a delivered child of such a parent by its own id.
    ///
    /// # Errors
    ///
    /// Everything [`erase_workflow_payloads`] returns.
    pub async fn erase_workflow_payloads_with_pool(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        _reason: &str,
        pool: Option<&ShardedDbPool>,
    ) -> HarvestResult<EraseOutcome> {
        Box::pin(
            conn.transaction::<EraseOutcome, HarvestError, _>(async |conn| {
                // A `visited` set guards the unified downward traversal against
                // diamonds and any pathological `parent_id` cycle across all
                // three child sources (`harvest_workflow_executions`,
                // `harvest_execution_summaries`, and cross-shard pointers).
                let mut visited: HashSet<Uuid> = HashSet::new();
                erase_top_level(conn, exec_id, &mut visited, pool).await
            }),
        )
        .await
    }

    /// Top-level erase entry with gate-REJECT semantics (issue #495): a
    /// non-terminal execution → `Config` (409), a legal-held execution →
    /// `Config` (409). It falls back to a summary-only erase when retention has
    /// already deleted the execution row (issue #752, AC6). A terminal
    /// execution may be demoted into a `harvest_execution_summaries` row, with
    /// its full row collected. So a PII erase must scrub the summary too. It
    /// must SUCCEED when only the summary (or a lingering child-summary
    /// subtree) remains. A truly-unknown id still returns `NotFound` (404).
    async fn erase_top_level(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        visited: &mut HashSet<Uuid>,
        pool: Option<&ShardedDbPool>,
    ) -> HarvestResult<EraseOutcome> {
        visited.insert(exec_id.as_uuid());
        let now = Timestamp::now();
        match load_erase_gate_row(conn, exec_id).await {
            Ok(gate) => {
                if let Some(refusal) = gate.refusal(&exec_id, now) {
                    return Err(HarvestError::Config(refusal));
                }
                let mut outcome = scrub_execution_node(conn, exec_id, now, visited, pool).await?;
                // Scrub the matching summary (if any) in the same tx. A live
                // execution row and a summary are mutually exclusive in the
                // steady state, but this is harmless and idempotent.
                outcome.summary_scrubbed = erase_execution_summary(conn, exec_id).await?;
                Ok(outcome)
            }
            Err(HarvestError::NotFound(_)) => {
                // No execution row: scrub a lingering summary (and any
                // summarized child subtree) and report success on that basis.
                // Nothing at all found → NotFound (404).
                erase_summary_only_node(conn, exec_id, now, visited, pool)
                    .await?
                    .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
            }
            // A non-terminal execution (Config → 409) or a DB error propagates
            // unchanged.
            Err(e) => Err(e),
        }
    }

    /// Erase an execution's payloads at **every shard that still holds a copy
    /// of them**.
    ///
    /// Those are the live residence and every sealed source that a shard
    /// rebalance (issue #964) left behind. This is the entry point an erasure
    /// request must use on a sharded deployment. [`erase_workflow_payloads`]
    /// takes a connection, so it scrubs exactly one database. After a
    /// rebalance, an execution's bytes exist in two. The live copy is on the
    /// target. The sealed copy is on the source, and it stays readable until
    /// the source shard's own retention collects it. A scrub of only the shard
    /// the id currently routes to would report a clean erasure. Yet a complete
    /// copy of the subject's data would sit on another database. The erasure
    /// exists to prevent exactly that outcome.
    ///
    /// **The live residence is erased first, and its result is the answer.**
    /// It is the only copy whose state can answer the gate questions. A
    /// non-terminal run must be refused (409), and a legal hold must be
    /// honoured, *before* anything is destroyed anywhere. A sealed source
    /// always reads as terminal. A gate on it would let a live run be erased
    /// through its own stale shadow.
    ///
    /// Prior residences are then scrubbed in order and reported individually in
    /// [`EraseOutcome::prior_residences`]. A source copy that is already
    /// collected yields `NotFound` there, which is success. Nothing to scrub is
    /// not a gap. Every other failure propagates: an unscrubbed source copy is a
    /// compliance failure, not a partial one, so the caller must see it. The
    /// whole operation is idempotent, so a retry after such a failure is safe.
    ///
    /// On a single-shard deployment, and for any execution that has never been
    /// rebalanced, this is [`erase_workflow_payloads`] plus one pointer read.
    ///
    /// # Errors
    ///
    /// Everything [`erase_workflow_payloads`] returns. It also returns
    /// [`HarvestError::ShardUnavailable`] when a shard on the residence chain
    /// has no pool on this node. Then the erase cannot be shown to be complete,
    /// so it is not reported as complete.
    pub async fn erase_workflow_payloads_all_residences(
        pool: &ShardedDbPool,
        exec_id: ExecutionId,
        reason: &str,
    ) -> HarvestResult<EraseOutcome> {
        let chain = crate::shard_rebalance::residence_chain(pool, exec_id).await?;
        // `residence_chain` always yields at least the origin shard.
        let Some((live, priors)) = chain.split_last() else {
            return Err(HarvestError::Database(
                "residence chain resolved to no shard at all".to_string(),
            ));
        };

        // The live residence resolves tolerantly. A single-pool deployment
        // registers one pool under one shard id. The run's row is in it,
        // whatever its id's shard bits say. Prior residences below keep the
        // exact form. A sealed source is one specific database, and a fallback
        // to the default there would scrub the wrong copy.
        let mut conn = crate::shard_rebalance::conn_for_live_shard(pool, *live).await?;
        let mut outcome =
            erase_workflow_payloads_with_pool(&mut conn, exec_id, reason, Some(pool)).await?;
        drop(conn);

        for shard in priors {
            // A RETIRED shard is not an unreachable one. `with_shard_forwards`
            // refuses a forward for a shard that is still readable. So the
            // declaration is the operator's assertion that the shard is
            // decommissioned and its database gone. The decommission runbook
            // requires that before the pool is dropped. A fail-closed answer
            // would make every run that ever lived on a retired shard
            // permanently un-erasable, which is worse than no answer. It is
            // reported, not skipped silently. So the response never implies a
            // scrub of a copy that this node could not see.
            if crate::shard::ShardedDbPool::shard_is_retired(*shard) {
                outcome.retired_residences.push(shard.as_i32());
                continue;
            }
            let mut conn = crate::shard_rebalance::conn_for_shard(pool, *shard).await?;
            match erase_workflow_payloads_with_pool(&mut conn, exec_id, reason, Some(pool)).await {
                Ok(prior) => outcome.prior_residences.push(ErasedResidence {
                    shard_id: shard.as_i32(),
                    outcome: prior,
                }),
                // The sealed copy can legitimately be gone already. Retention on
                // the source shard collects it on its own schedule. A collected
                // copy holds nothing left to erase.
                Err(HarvestError::NotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(outcome)
    }

    /// Scrub the payload of a matching `harvest_execution_summaries` row
    /// (issue #752, AC6).
    ///
    /// Tombstones `result` and `search_attrs`, leaving `error` intact
    /// (consistent with the #495 stance of retaining operational error text).
    /// Returns `true` when a summary row existed and was scrubbed, `false` when
    /// none exists. Idempotent.
    ///
    /// # Errors
    ///
    /// [`HarvestError::Database`] on any persistence failure.
    pub async fn erase_execution_summary(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<bool> {
        let tombstone = erasure_tombstone();
        let updated = diesel::update(harvest_execution_summaries::table.find(exec_id.as_uuid()))
            .set((
                harvest_execution_summaries::result.eq(Some(&tombstone)),
                harvest_execution_summaries::search_attrs.eq(Some(&tombstone)),
            ))
            .execute(conn)
            .await
            .map_err(database_error)?;
        Ok(updated > 0)
    }

    /// A boxed future yielding an optional erase outcome (a summary-only node
    /// that turns out to reference nothing yields `None`).
    type OptEraseFuture<'a> =
        Pin<Box<dyn Future<Output = HarvestResult<Option<EraseOutcome>>> + Send + 'a>>;

    /// Erase one CHILD execution (row present, terminal, not held) and cascade.
    ///
    /// Scrubs the child's events/row/signals/deliveries/DLQ and its own summary
    /// (if any), then recurses into its children. Boxed to satisfy the async
    /// recursion requirement.
    fn erase_child_execution_node<'a>(
        conn: &'a mut AsyncPgConnection,
        exec_id: ExecutionId,
        now: Timestamp,
        visited: &'a mut HashSet<Uuid>,
        pool: Option<&'a ShardedDbPool>,
    ) -> EraseFuture<'a> {
        Box::pin(async move {
            let mut outcome = scrub_execution_node(conn, exec_id, now, visited, pool).await?;
            outcome.summary_scrubbed = erase_execution_summary(conn, exec_id).await?;
            Ok(outcome)
        })
    }

    /// Erase a summary-ONLY node (issue #752, AC6): the execution row is gone
    /// (retention-collected), only a `harvest_execution_summaries` row remains.
    ///
    /// Tombstones the summary's `result`/`search_attrs` and recurses into its
    /// children via the same two-source lookup (a summarized child may itself
    /// have summarized grandchildren, linked by `parent_id`). Returns `None`
    /// only when nothing at all is found for `exec_id`: no summary, children,
    /// skips, or failures. So a truly-unknown top-level id still 404s.
    fn erase_summary_only_node<'a>(
        conn: &'a mut AsyncPgConnection,
        exec_id: ExecutionId,
        now: Timestamp,
        visited: &'a mut HashSet<Uuid>,
        pool: Option<&'a ShardedDbPool>,
    ) -> OptEraseFuture<'a> {
        Box::pin(async move {
            // Issue #3047: each erasure hook reads the history before the
            // tombstone. A copy that a hook cannot delete is a failure.
            let hooked = hook_failures(conn, exec_id).await?;
            let summary_scrubbed = erase_execution_summary(conn, exec_id).await?;

            // Issue #958: on the opt-in partitioned layout, the execution row's
            // deletion no longer cascades into `harvest_events`. So the full
            // PII-bearing `event_data` of a retention-collected (or summarized,
            // #752) execution can stay there as orphan rows. They stay until the
            // partition sweeper reclaims the whole cohort. A legal hold or a
            // long-running sibling can defer that indefinitely.
            //
            // Without this, a data-subject erasure request for such an
            // execution returned 200 with `events_scrubbed: 0` and "summary
            // scrubbed". The plaintext survived in the event log. That broke
            // the #495 tombstoning contract exactly where #752 promised it
            // still held. `scrub_events` already works on orphans, because it
            // filters on `workflow_exec_id` alone. So it only had to be called.
            let (events_scrubbed, fields_tombstoned) = scrub_events(conn, exec_id).await?;
            // The live execution row is gone. But retention deliberately leaves
            // non-DELIVERED completion deliveries and CALLBACK DLQ rows behind,
            // both keyed on `workflow_exec_id`. Each holds a frozen copy of the
            // workflow's own result/error PII. Scrub them here too (issue
            // #752). Else a summarized run returns 200 while retryable /
            // redrivable PII survives.
            let (completion_deliveries_scrubbed, dead_letters_scrubbed) =
                scrub_payload_copies(conn, exec_id).await?;
            // No foreign key and no purge removes an outbox row. So a waiting
            // trigger start still holds a copy of the erased output.
            let trigger_outbox_rows_deleted = drop_trigger_starts(conn, exec_id).await?;
            // Issue #3075: a live key is data to erase, even with no row
            // left. Retention deletes the key with the run, so a key here
            // is rare. The run row is gone, so no later attempt can add a
            // key. So this path leaves no marker: no retention pass would
            // ever delete one.
            let key_destroyed = drop_write_ledger_keys(conn, exec_id).await?;
            let own_shard = load_summary_shard(conn, exec_id).await?;
            let (children, skipped_children, mut failures) =
                cascade_children(conn, exec_id, own_shard, now, visited, pool).await?;
            failures.splice(0..0, hooked);
            // The run row is gone, so a linked target run names the tenant.
            let targets = cascade_trigger_targets(
                conn,
                exec_id,
                TargetTenant::Unknown,
                own_shard,
                now,
                visited,
                pool,
            )
            .await?;
            if !summary_scrubbed
                && !key_destroyed
                && completion_deliveries_scrubbed == 0
                && dead_letters_scrubbed == 0
                && trigger_outbox_rows_deleted == 0
                && children.is_empty()
                && skipped_children.is_empty()
                && failures.is_empty()
                && events_scrubbed == 0
                && targets.is_empty()
            {
                return Ok(None);
            }
            let mut outcome = EraseOutcome {
                execution_id: exec_id.to_string(),
                events_scrubbed,
                fields_tombstoned,
                execution_row_scrubbed: false,
                summary_scrubbed,
                signals_scrubbed: 0,
                // A summary-only node has no live execution row, but its log
                // rows cascade-deleted with it, so there is nothing to remove.
                logs_deleted: 0,
                stream_chunks_deleted: 0,
                // The ledger rows cascade-deleted with the execution row.
                ledger_rows_deleted: 0,
                // The cascade from the execution row removed its projection
                // row (issue #2259).
                entity_states_scrubbed: 0,
                completion_deliveries_scrubbed,
                dead_letters_scrubbed,
                trigger_outbox_rows_deleted,
                children,
                skipped_children,
                failures,
                trigger_targets: Vec::new(),
                skipped_trigger_targets: Vec::new(),
                prior_residences: Vec::new(),
                retired_residences: Vec::new(),
            };
            targets.attach(&mut outcome);
            Ok(Some(outcome))
        })
    }

    /// Scrub event rows for one execution; return `(events_scrubbed, fields_tombstoned)`.
    async fn scrub_events(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<(usize, usize)> {
        let raw_events = harvest_events::table
            .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
            .select((harvest_events::id, harvest_events::event_data))
            .load::<(i64, serde_json::Value)>(conn)
            .await
            .map_err(database_error)?;

        let mut events_scrubbed = 0usize;
        let mut fields_tombstoned = 0usize;
        // The append-only guard trigger rejects an `event_data` rewrite
        // without this sanction (issue #1817). Every caller runs inside the
        // erase transaction, so the setting reaches each UPDATE below.
        crate::append_only::sanction(conn, crate::append_only::EventRewrite::Erase).await?;
        for (row_id, mut event_data) in raw_events {
            let count = tombstone_payload_fields(&mut event_data);
            if count > 0 {
                // Keyed on `workflow_exec_id` as well as the row id.
                //
                // This does NOT prune partitions. The partition key is
                // `cohort`, the row's append instant. So an execution's history
                // genuinely spans partitions, and no predicate on
                // `workflow_exec_id` can narrow the set. It does buy a usable
                // index. On the partitioned layout, a bare `id` predicate has no
                // index at all, because the primary key is `(id, cohort)`. Then
                // every partition would be sequentially scanned per row.
                // `(workflow_exec_id, id)` matches
                // `idx_harvest_events_history_page` in each of them.
                //
                // The predicate is strictly narrower than `find(row_id)`. The
                // rows were just selected FOR this execution, and `id` is
                // globally unique from a single sequence. So the unpartitioned
                // layout behaves identically.
                diesel::update(
                    harvest_events::table
                        .filter(harvest_events::id.eq(row_id))
                        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid())),
                )
                .set(harvest_events::event_data.eq(event_data))
                .execute(conn)
                .await
                .map_err(database_error)?;
                events_scrubbed += 1;
                fields_tombstoned += count;
            }
        }
        crate::append_only::revoke(conn).await?;
        Ok((events_scrubbed, fields_tombstoned))
    }

    /// Collect child execution ids from BOTH the live-execution table and the
    /// summary table (issue #752), deduped and in a stable order.
    ///
    /// A terminal child is independently retention-eligible. So when a parent
    /// is erased, a child may exist as a live row, as a summary-only row, or
    /// (transiently) neither. The union of both sources lets the erase cascade
    /// reach a child that is already demoted into a summary, with its own
    /// execution row collected.
    async fn collect_child_ids(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<Vec<Uuid>> {
        let exec_children = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::parent_id.eq(Some(exec_id.as_uuid())))
            .select(harvest_workflow_executions::id)
            .load::<Uuid>(conn)
            .await
            .map_err(database_error)?;
        let summary_children = harvest_execution_summaries::table
            .filter(harvest_execution_summaries::parent_id.eq(Some(exec_id.as_uuid())))
            .select(harvest_execution_summaries::execution_id)
            .load::<Uuid>(conn)
            .await
            .map_err(database_error)?;

        let mut seen: HashSet<Uuid> = HashSet::new();
        let mut ids = Vec::with_capacity(exec_children.len() + summary_children.len());
        for id in exec_children.into_iter().chain(summary_children) {
            if seen.insert(id) {
                ids.push(id);
            }
        }
        Ok(ids)
    }

    /// Children placed on another shard (issue #956), read from the outbox
    /// pointer on `exec_id`'s OWN shard (issue #1263 item 10).
    ///
    /// Neither of [`collect_child_ids`]'s two sources can ever hold a
    /// cross-shard child's id: that child's row lives entirely on its target
    /// shard, never on the parent's. `harvest_cross_shard_children` names
    /// it until the relay retires the row. [`collect_started_child_ids`]
    /// names it after that.
    ///
    /// Returns `(child_exec_id, target_shard, status)` triples so the caller
    /// can route each to its own database.
    async fn collect_cross_shard_child_ids(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<Vec<(Uuid, i32, String)>> {
        harvest_cross_shard_children::table
            .filter(harvest_cross_shard_children::parent_exec_id.eq(exec_id.as_uuid()))
            .select((
                harvest_cross_shard_children::child_exec_id,
                harvest_cross_shard_children::target_shard,
                harvest_cross_shard_children::status,
            ))
            .load::<(Uuid, i32, String)>(conn)
            .await
            .map_err(database_error)
    }

    /// Tombstone the payload-bearing fields inside a cross-shard child's own
    /// outbox `child_spec` copy (issue #1263 item 10 follow-up).
    ///
    /// `child_spec` carries the child's `input` un-encoded — never through
    /// [`crate::payload_codec::PayloadCodecs`] — plus its `context_headers`.
    /// This row lives on the PARENT's own shard. It is a second, fully
    /// reachable copy of the child's PII. The target-shard scrub never
    /// touches it.
    ///
    /// Only called once the target-shard gate has confirmed the child was
    /// ACTUALLY erased. Not merely on `status = STARTED` (issue #1263 item
    /// 10 follow-up). A `STARTED` child still running, or under an active
    /// legal hold, is correctly preserved by that gate. Scrubbing its
    /// outbox copy regardless would destroy PII for a child this call must
    /// report as preserved, not erased. A `PENDING_START` row must NOT be
    /// touched either way: the relay still needs that exact input to
    /// create the child. See [`cascade_children`].
    ///
    /// Best-effort on a concurrent retire. If the row is gone by the time
    /// this runs, there is nothing left to scrub. The caller's own remote
    /// lookup independently reports whatever that implies.
    async fn scrub_cross_shard_child_spec(
        conn: &mut AsyncPgConnection,
        child_exec_id: Uuid,
    ) -> HarvestResult<()> {
        let Some(mut spec_json): Option<serde_json::Value> = harvest_cross_shard_children::table
            .find(child_exec_id)
            .select(harvest_cross_shard_children::child_spec)
            .first(conn)
            .await
            .optional()
            .map_err(database_error)?
        else {
            return Ok(());
        };
        // An encoded spec is one opaque cell (issue #2043). The shared rule
        // replaces it whole.
        tombstone_child_spec(&mut spec_json);
        diesel::update(harvest_cross_shard_children::table.find(child_exec_id))
            .set(harvest_cross_shard_children::child_spec.eq(spec_json))
            .execute(conn)
            .await
            .map_err(database_error)?;
        Ok(())
    }

    /// Resolve ONE child, already known to live on `conn`, into exactly one of
    /// erased / skipped / failed.
    ///
    /// Shared by [`cascade_children`]'s same-shard and cross-shard branches
    /// (issue #1263 item 10). A child found live-and-terminal,
    /// live-and-held, live-and-non-terminal, or summary-only is resolved
    /// identically either way. It does not matter whether `conn` is the
    /// parent's own connection, or a freshly checked-out one for the
    /// child's target shard.
    ///
    /// Never propagates a `HarvestResult` error itself. Every failure
    /// becomes an [`EraseFailure`] entry instead, so one child's database
    /// error never stops the check on any other child.
    async fn erase_one_child(
        conn: &mut AsyncPgConnection,
        child_exec_id: ExecutionId,
        now: Timestamp,
        visited: &mut HashSet<Uuid>,
        pool: Option<&ShardedDbPool>,
    ) -> (
        Option<EraseOutcome>,
        Option<SkippedChild>,
        Option<EraseFailure>,
    ) {
        match resolve_node(conn, child_exec_id, now, visited, pool).await {
            Ok(TargetResolution::Erased(outcome)) => (Some(*outcome), None, None),
            Ok(TargetResolution::Skipped(skip)) => (None, Some(skip), None),
            // `Gone` = the summary vanished between the listing read and
            // here (a concurrent GC race): nothing to do.
            Ok(TargetResolution::Gone) => (None, None, None),
            Err(e) => (
                None,
                None,
                Some(EraseFailure {
                    execution_id: child_exec_id.to_string(),
                    reason: e.to_string(),
                }),
            ),
        }
    }

    /// Resolve one node of a cascade, already known to live on `conn`, into
    /// erased, skipped or gone.
    ///
    /// The cascade of children and the cascade of trigger targets share it,
    /// so both apply the same gates.
    ///
    /// - It re-reads the state and the hold under a `FOR UPDATE` row lock.
    ///   The erase transaction of the caller locks only the
    ///   caller row. The lock here serializes against `set_legal_hold`, so a
    ///   hold placed on this node after an unlocked list read is still seen.
    /// - A node that is not terminal is a skip. A held node is a deliberate
    ///   skip, not a failure. Its events stay intact.
    /// - A node with no execution row is a summary-only node. A summary
    ///   row of a node on another shard is on that shard,
    ///   where `conn` already is.
    ///
    /// Every database error propagates to the caller.
    async fn resolve_node(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        now: Timestamp,
        visited: &mut HashSet<Uuid>,
        pool: Option<&ShardedDbPool>,
    ) -> HarvestResult<TargetResolution> {
        match load_erase_gate_row(conn, exec_id).await {
            Ok(gate) => {
                // A rebalance leaves a sealed copy that forwards to the live
                // copy (issue #964). A sealed copy always reads as terminal,
                // so it must not answer the gate.
                if let Some(live) = crate::shard_rebalance::forward_of_held_row(conn, exec_id).await
                {
                    return resolve_moved_node(conn, exec_id, live, now, visited, pool).await;
                }
                if let Some(skip) = gate.child_skip(&exec_id, now) {
                    return Ok(TargetResolution::Skipped(skip));
                }
                erase_child_execution_node(conn, exec_id, now, visited, pool)
                    .await
                    .map(|outcome| TargetResolution::Erased(Box::new(outcome)))
            }
            Err(HarvestError::NotFound(_)) => {
                Ok(erase_summary_only_node(conn, exec_id, now, visited, pool)
                    .await?
                    .map_or(TargetResolution::Gone, |outcome| {
                        TargetResolution::Erased(Box::new(outcome))
                    }))
            }
            Err(e) => Err(e),
        }
    }

    /// Resolve a node whose row on `conn` is a sealed copy that forwards to
    /// the shard `live`.
    ///
    /// The live copy answers the gate, in a transaction of its own. Only an
    /// erased or a gone live copy lets the cascade scrub the sealed copies.
    /// A held or a running live copy keeps every copy intact. Each sealed
    /// copy goes into [`EraseOutcome::prior_residences`] of the node, as
    /// [`erase_workflow_payloads_all_residences`] reports one for a top
    /// node. The live copy lists each earlier residence, so a collapsed
    /// forward pointer skips none.
    fn resolve_moved_node<'a>(
        conn: &'a mut AsyncPgConnection,
        exec_id: ExecutionId,
        live: ShardId,
        now: Timestamp,
        visited: &'a mut HashSet<Uuid>,
        pool: Option<&'a ShardedDbPool>,
    ) -> ResolveFuture<'a> {
        Box::pin(async move {
            let held = crate::shard_rebalance::shard_of_held_row(conn, exec_id)
                .await
                .unwrap_or_else(|| exec_id.shard());
            let Some(pool) = pool else {
                return Err(HarvestError::ShardUnavailable {
                    shard_id: live.as_i32(),
                    reason: format!(
                        "the copy on shard {held} is sealed, and this erase call was given \
                         no ShardedDbPool to reach the live copy"
                    ),
                });
            };
            let mut live_conn = checkout_bounded(pool, live.as_i32()).await?;
            let (resolution, priors) = Box::pin(live_conn.transaction::<_, HarvestError, _>(
                async |live_conn| {
                    let resolution =
                        Box::pin(resolve_node(live_conn, exec_id, now, visited, Some(pool)))
                            .await?;
                    let priors = match resolution {
                        TargetResolution::Skipped(_) => Vec::new(),
                        _ => prior_residences_on(live_conn, exec_id).await?,
                    };
                    Ok((resolution, priors))
                },
            ))
            .await?;
            drop(live_conn);
            let mut outcome = match resolution {
                TargetResolution::Skipped(skip) => return Ok(TargetResolution::Skipped(skip)),
                TargetResolution::Erased(outcome) => *outcome,
                TargetResolution::Gone => {
                    // Retention collected the live copy, so the sealed copy
                    // holds the last payloads.
                    let here =
                        erase_child_execution_node(conn, exec_id, now, visited, Some(pool)).await?;
                    return Ok(TargetResolution::Erased(Box::new(here)));
                }
            };
            let here = erase_child_execution_node(conn, exec_id, now, visited, Some(pool)).await?;
            outcome.prior_residences.push(ErasedResidence {
                shard_id: held.as_i32(),
                outcome: here,
            });
            for prior in priors {
                if prior == held || prior == live {
                    continue;
                }
                if ShardedDbPool::shard_is_retired(prior) {
                    outcome.retired_residences.push(prior.as_i32());
                    continue;
                }
                let mut prior_conn = checkout_bounded(pool, prior.as_i32()).await?;
                let erased = Box::pin(prior_conn.transaction::<_, HarvestError, _>(
                    async |prior_conn| {
                        match load_erase_gate_row(prior_conn, exec_id).await {
                            Ok(_) => erase_child_execution_node(
                                prior_conn,
                                exec_id,
                                now,
                                visited,
                                Some(pool),
                            )
                            .await
                            .map(Some),
                            // Retention on that shard collected its sealed copy.
                            Err(HarvestError::NotFound(_)) => Ok(None),
                            Err(e) => Err(e),
                        }
                    },
                ))
                .await?;
                drop(prior_conn);
                if let Some(erased) = erased {
                    outcome.prior_residences.push(ErasedResidence {
                        shard_id: prior.as_i32(),
                        outcome: erased,
                    });
                }
            }
            Ok(TargetResolution::Erased(Box::new(outcome)))
        })
    }

    /// The residence history of one row.
    #[derive(diesel::QueryableByName)]
    struct PriorShardsRow {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
        shards: Option<serde_json::Value>,
    }

    /// Each shard that `exec_id` lived on before the shard of `conn`, as its
    /// row or its summary there records it. The array is the same one that
    /// `residence_chain` reads.
    async fn prior_residences_on(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<Vec<ShardId>> {
        let row: Option<PriorShardsRow> = diesel::sql_query(
            "SELECT COALESCE(e.migrated_from_shards, s.migrated_from_shards) AS shards \
               FROM (SELECT $1::uuid AS id) k \
               LEFT JOIN harvest_workflow_executions e ON e.id = k.id \
               LEFT JOIN harvest_execution_summaries s ON s.execution_id = k.id",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .get_result(conn)
        .await
        .optional()
        .map_err(database_error)?;
        let Some(shards) = row.and_then(|row| row.shards) else {
            return Ok(Vec::new());
        };
        let shards: Vec<i32> = serde_json::from_value(shards).map_err(|e| {
            HarvestError::Database(format!(
                "execution {exec_id} has an undecodable migrated_from_shards residence history: {e}"
            ))
        })?;
        Ok(shards.into_iter().map(ShardId::new).collect())
    }

    /// Check out a connection to `shard` within a bound.
    ///
    /// A bare `pool.get().await` can wait forever. The caller keeps its own connection checked out for the
    /// whole recursive descent, and the top-level call keeps a transaction
    /// open on it. Picture a node on shard A with a node on B, and a node
    /// on B with a node back on A. Once a pool is small or busy, that
    /// reciprocal chain can deadlock here. The bound turns that hang into a
    /// reportable failure, as `worker::shard_acquire_bound` does.
    async fn checkout_bounded(
        pool: &ShardedDbPool,
        shard: i32,
    ) -> HarvestResult<crate::replication::FencedConn> {
        tokio::time::timeout(
            crate::worker::MIN_SHARD_ACQUIRE_BOUND,
            crate::shard_rebalance::conn_for_shard(pool, ShardId::new(shard)),
        )
        .await
        .unwrap_or_else(|_| {
            Err(HarvestError::ShardUnavailable {
                shard_id: shard,
                reason: format!(
                    "pool checkout did not complete within {:?}",
                    crate::worker::MIN_SHARD_ACQUIRE_BOUND
                ),
            })
        })
    }

    /// `true` when the node `exec_id` on shard `own` and the shard `target`
    /// share one physical database.
    ///
    /// A small deployment can map two logical shards onto the same pool. A
    /// second checkout from a pool that this call already
    /// holds one from can starve a `max_size = 1` pool. So a caller reuses
    /// its own connection for an aliased shard. A node with no known shard
    /// takes the shard that its id routes to.
    fn same_database(
        pool: &ShardedDbPool,
        own: Option<i32>,
        exec_id: ExecutionId,
        target: i32,
    ) -> bool {
        own.and_then(|shard| pool.exact_pool_for(ShardId::new(shard)))
            .or_else(|| pool.exact_pool_for_execution(exec_id))
            .zip(pool.exact_pool_for(ShardId::new(target)))
            .is_some_and(|(own_pool, target_pool)| {
                crate::external_target_location::same_underlying_pool(own_pool, target_pool)
            })
    }

    /// Cascade erasure to child executions, child summaries, AND cross-shard
    /// children; return (children, skipped, failures).
    ///
    /// Long by construction. The cross-shard branch alone must gate
    /// outbox scrubbing on erase eligibility, detect pool aliasing, bound
    /// its own checkout, and branch on outbox status. Splitting it into
    /// smaller helpers would scatter one decision across several
    /// functions a reader would have to reassemble.
    ///
    /// For each SAME-shard child id (from either of [`collect_child_ids`]'s
    /// two sources, deduped): a live terminal, non-held execution row is
    /// scrubbed and recursed. A non-terminal or held row is skipped. A child
    /// with no execution row is a summary-only node, whose summary (and any
    /// summarized grandchildren) is scrubbed recursively.
    ///
    /// Each CROSS-SHARD child (issue #1263 item 10) is routed to its own
    /// target shard via `pool` and resolved by the identical
    /// [`erase_one_child`] logic there. A target this call cannot reach —
    /// no `pool`, an unreachable shard, or a genuine failure mid-erase —
    /// is reported as an [`EraseFailure`]. Never silently dropped: an erase
    /// must not claim success over PII it could not verify was scrubbed.
    #[allow(clippy::too_many_lines)]
    async fn cascade_children(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        own_shard: Option<i32>,
        now: Timestamp,
        visited: &mut HashSet<Uuid>,
        pool: Option<&ShardedDbPool>,
    ) -> HarvestResult<(Vec<EraseOutcome>, Vec<SkippedChild>, Vec<EraseFailure>)> {
        let mut children = Vec::new();
        let mut skipped_children = Vec::new();
        let mut failures = Vec::new();
        // Rows this call itself confirmed erased, tracked separately from
        // `visited` (issue #1263 item 10 follow-up). Pool aliasing (issue
        // #1146) can put a cross-shard child's execution row in the SAME
        // physical database as this parent. The loop below can then see it
        // through `parent_id`, before the cross-shard loop ever runs.
        // The cross-shard loop still needs to know whether that first
        // sighting erased the row, not merely that it saw the id. That is
        // what decides whether to scrub the outbox's own `child_spec` copy.
        let mut erased_ids: HashSet<Uuid> = HashSet::new();

        for child_uuid in collect_child_ids(conn, exec_id).await? {
            // Guard against diamonds / pathological parent_id cycles.
            if !visited.insert(child_uuid) {
                continue;
            }
            let child_exec_id = ExecutionId::from_uuid(child_uuid);
            let (erased, skipped, failed) =
                erase_one_child(conn, child_exec_id, now, visited, pool).await;
            if erased.is_some() {
                erased_ids.insert(child_uuid);
            }
            children.extend(erased);
            skipped_children.extend(skipped);
            failures.extend(failed);
        }

        for (child_uuid, target_shard, status) in
            collect_cross_shard_child_ids(conn, exec_id).await?
        {
            if !visited.insert(child_uuid) {
                // The same-shard loop above already resolved this exact row
                // (pool aliasing put it in both places). Do not erase it a
                // second time. Still scrub its outbox `child_spec` copy if
                // that first pass actually erased it. This loop is the only
                // place that touches the outbox row at all.
                if erased_ids.contains(&child_uuid)
                    && let Err(e) = scrub_cross_shard_child_spec(conn, child_uuid).await
                {
                    failures.push(EraseFailure {
                        execution_id: ExecutionId::from_uuid(child_uuid).to_string(),
                        reason: e.to_string(),
                    });
                }
                continue;
            }
            let child_exec_id = ExecutionId::from_uuid(child_uuid);
            let Some(pool) = pool else {
                failures.push(RemoteChild::unreached_without_pool(
                    child_exec_id,
                    target_shard,
                ));
                continue;
            };
            let target = ShardTarget {
                own_shard,
                target_shard,
                check_parent: false,
            };
            let outcome =
                erase_on_shard(conn, exec_id, child_exec_id, target, now, visited, pool).await;
            match outcome {
                // Nothing at all on the target shard. What this means
                // depends on `status` (issue #1263 item 10 follow-up).
                //
                // `PENDING_START`: the relay has not created the child yet
                // (Finding B). The outbox row is still live, so this is not
                // the retired-pointer case
                // [`erase_workflow_payloads_with_pool`]'s scope-boundary
                // note describes. Report it as outstanding rather than
                // silently passing over it as a clean success.
                //
                // `STARTED`: creation already committed. Absence now means
                // the target shard's own retention already purged the
                // execution and its summary. Most often that is because
                // terminal delivery to the parent ran later than that
                // horizon. Retrying can never make the row reappear, so
                // this is NOT the `PENDING_START` case above. Scrub the
                // outbox's own
                // surviving `child_spec` copy, the one thing still
                // reachable, and stop: there is nothing left to wait for.
                Ok((None, None, None)) => {
                    if relay_spec_scrub(false, true, &status) {
                        if let Err(e) = scrub_cross_shard_child_spec(conn, child_uuid).await {
                            failures.push(EraseFailure {
                                execution_id: child_exec_id.to_string(),
                                reason: e.to_string(),
                            });
                        }
                    } else {
                        skipped_children.push(SkippedChild {
                            execution_id: child_exec_id.to_string(),
                            state: status,
                            reason: Some(
                                "cross-shard child not yet visible on its target shard; retry \
                                 this erasure once the relay creates it"
                                    .to_string(),
                            ),
                        });
                    }
                }
                Ok((erased, skipped, failed)) => {
                    // The outbox's own `child_spec` copy of the child's
                    // `input` is a second, always-locally-reachable PII
                    // residence (Finding A). Scrub it only once
                    // `erase_one_child` on the target shard confirms this
                    // child was ACTUALLY erased. Not merely `STARTED`
                    // (issue #1263 item 10 follow-up). A `STARTED` child
                    // still running, or under an active legal hold, is
                    // correctly preserved on its own shard by that same
                    // gate. Scrubbing the outbox copy regardless would
                    // destroy PII for a child this erase just reported as
                    // skipped, not erased.
                    if relay_spec_scrub(erased.is_some(), false, &status)
                        && let Err(e) = scrub_cross_shard_child_spec(conn, child_uuid).await
                    {
                        failures.push(EraseFailure {
                            execution_id: child_exec_id.to_string(),
                            reason: e.to_string(),
                        });
                    }
                    children.extend(erased);
                    skipped_children.extend(skipped);
                    failures.extend(failed);
                }
                Err(e) => failures.push(EraseFailure {
                    execution_id: child_exec_id.to_string(),
                    reason: e.to_string(),
                }),
            }
        }

        // The relay deletes its row once it delivers the terminal of the
        // child. The history of the parent is append-only, so it still names
        // that child. `own` is the shard that the row of this node lives on
        // now, which a rebalance can change. A child id that names no shard
        // of the pool is a legacy id. The relay never placed such a child.
        let own = own_shard.map_or_else(|| exec_id.shard(), ShardId::new);
        // A purge removes the history. The summary keeps the children on
        // other shards as links. `remote_children` takes each child once.
        let mut started = collect_started_child_ids(conn, exec_id).await?;
        started.extend(crate::summary_child_links::of_parent(conn, exec_id).await?);
        let deployment = pool.is_none().then(DeploymentShards::installed);
        let unplaced = |child: ExecutionId| match (pool, &deployment) {
            (Some(pool), _) => pool
                .exact_pool_for(pool.routed_shard_for_execution(child))
                .is_none(),
            (None, Some(deployment)) => deployment.never_placed(child),
            (None, None) => false,
        };
        for remote in remote_children(&[], &started, own, |child| {
            visited.contains(&child.as_uuid()) || unplaced(child)
        }) {
            visited.insert(remote.child.as_uuid());
            let Some(pool) = pool else {
                failures.push(RemoteChild::unreached_without_pool(
                    remote.child,
                    remote.target_shard,
                ));
                continue;
            };
            let target = ShardTarget {
                own_shard: Some(own.as_i32()),
                target_shard: pool.routed_shard_for_execution(remote.child).as_i32(),
                check_parent: true,
            };
            // The local pass has read the database of an aliased shard.
            if same_database(pool, target.own_shard, exec_id, target.target_shard) {
                continue;
            }
            match erase_on_shard(conn, exec_id, remote.child, target, now, visited, pool).await {
                Ok((erased, skipped, failed)) => {
                    children.extend(erased);
                    skipped_children.extend(skipped);
                    failures.extend(failed);
                }
                Err(e) => failures.push(remote.unreached(&e.to_string())),
            }
        }

        Ok((children, skipped_children, failures))
    }

    /// The shards of the deployment, for an erasure with no pool.
    ///
    /// The erasure then cannot reach another shard. It reads the installed
    /// router and pool to know which child ids name a shard at all.
    struct DeploymentShards {
        /// `true` when this process installed a pool or a router. A
        /// maintenance process with a connection only knows no topology.
        known: bool,
        /// `false` when the installed pool and router name at most one
        /// shard. An unreadable pool lock reads as more than one.
        multi_shard: bool,
        /// The installed router, if any.
        router: Option<crate::shard::ShardRouter>,
    }

    impl DeploymentShards {
        /// The shards of the installed router and pool.
        fn installed() -> Self {
            let router = crate::external_target_location::global_router_snapshot();
            // An unreadable pool lock counts as an installed pool, so the
            // multi-shard answer below decides.
            let pool = crate::shard::GLOBAL_SHARDED_POOL
                .read()
                .map_or(true, |guard| guard.is_some());
            Self {
                known: pool || router.is_some(),
                multi_shard: crate::external_target_location::deployment_is_multi_shard(),
                router,
            }
        }

        /// `true` when no run can live on the shard that `child` names, so
        /// the relay never placed it on another shard.
        ///
        /// A deployment of one shard places no child on another shard. A
        /// legacy child id carries random high bytes. Such an id names no
        /// readable shard of the router and no retired one. A process with
        /// no installed pool and no router cannot tell. A deployment of
        /// several shards with no router cannot tell either. In both cases
        /// the child stays a failure that names it.
        fn never_placed(&self, child: ExecutionId) -> bool {
            if !self.known {
                return false;
            }
            if !self.multi_shard {
                return true;
            }
            let shard = child.shard();
            self.router.as_ref().is_some_and(|router| {
                !shard.is_unencoded()
                    && !router.readable_shards().contains(&shard)
                    && !ShardedDbPool::shard_is_retired(shard)
            })
        }
    }

    #[cfg(test)]
    mod deployment_shards_tests {
        use super::DeploymentShards;
        use crate::types::{ExecutionId, ShardId};

        #[test]
        fn an_unknown_topology_places_every_child_somewhere() {
            let unknown = DeploymentShards {
                known: false,
                multi_shard: false,
                router: None,
            };
            assert!(!unknown.never_placed(ExecutionId::new_for_shard(ShardId::new(1))));
        }

        #[test]
        fn a_known_single_shard_deployment_places_no_child_elsewhere() {
            let single = DeploymentShards {
                known: true,
                multi_shard: false,
                router: None,
            };
            assert!(single.never_placed(ExecutionId::new_for_shard(ShardId::new(1))));
        }

        #[test]
        fn several_shards_with_no_router_keep_the_failure() {
            let several = DeploymentShards {
                known: true,
                multi_shard: true,
                router: None,
            };
            assert!(!several.never_placed(ExecutionId::new_for_shard(ShardId::new(1))));
        }
    }

    /// Where [`erase_on_shard`] erases a child.
    #[derive(Debug, Clone, Copy)]
    struct ShardTarget {
        /// The shard that the row of the parent lives on now, if known.
        own_shard: Option<i32>,
        /// The shard that holds the child.
        target_shard: i32,
        /// `true` when only the history of the parent names the child. A
        /// reset or a fork copies such a start event from its source. So
        /// the row of the child must name this parent, as
        /// [`named_child_belongs`] rules.
        check_parent: bool,
    }

    /// Erase the child `child_exec_id` on the shard of `target`, in a
    /// transaction of its own.
    ///
    /// The checkout is bounded, and an aliased shard reuses `conn`. See
    /// `checkout_bounded` and `same_database`.
    async fn erase_on_shard(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        child_exec_id: ExecutionId,
        target: ShardTarget,
        now: Timestamp,
        visited: &mut HashSet<Uuid>,
        pool: &ShardedDbPool,
    ) -> HarvestResult<(
        Option<EraseOutcome>,
        Option<SkippedChild>,
        Option<EraseFailure>,
    )> {
        if same_database(pool, target.own_shard, exec_id, target.target_shard) {
            return Ok(erase_one_child(conn, child_exec_id, now, visited, Some(pool)).await);
        }
        let mut target_conn = checkout_bounded(pool, target.target_shard).await?;
        Box::pin(
            target_conn.transaction::<_, HarvestError, _>(async |target_conn| {
                if target.check_parent
                    && !named_child_belongs(
                        stored_parent_of(target_conn, child_exec_id).await?,
                        exec_id,
                    )
                {
                    return Ok((None, None, None));
                }
                Ok(erase_one_child(target_conn, child_exec_id, now, visited, Some(pool)).await)
            }),
        )
        .await
    }

    /// The parent that the row or the summary of `exec_id` names, as
    /// [`StoredParent`] reads it.
    async fn stored_parent_of(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<StoredParent> {
        let run: Option<Option<Uuid>> = harvest_workflow_executions::table
            .find(exec_id.as_uuid())
            .select(harvest_workflow_executions::parent_id)
            .first(conn)
            .await
            .optional()
            .map_err(database_error)?;
        let stored = match run {
            Some(parent) => Some(parent),
            None => harvest_execution_summaries::table
                .find(exec_id.as_uuid())
                .select(harvest_execution_summaries::parent_id)
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?,
        };
        Ok(stored.map_or(StoredParent::NoRow, |parent| {
            StoredParent::Row(parent.map(ExecutionId::from_uuid))
        }))
    }

    /// The children that the history of `exec_id` names as started, in
    /// history order.
    ///
    /// The id is not a payload field, so an erased history keeps it.
    async fn collect_started_child_ids(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<Vec<ExecutionId>> {
        let events: Vec<serde_json::Value> = harvest_events::table
            .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
            .filter(harvest_events::event_type.eq_any(CHILD_START_EVENT_TYPES))
            .order(harvest_events::event_id.asc())
            .select(harvest_events::event_data)
            .load(conn)
            .await
            .map_err(database_error)?;
        events
            .iter()
            .map(|event| {
                event["data"]["child_id"]
                    .as_str()
                    .and_then(|id| id.parse().ok())
                    .ok_or_else(|| {
                        HarvestError::Database(format!(
                            "a child start event of {exec_id} names no valid child id"
                        ))
                    })
            })
            .collect()
    }

    /// Load the execution's `state` and legal-hold columns for the erase gates,
    /// acquiring a `FOR UPDATE` row lock.
    ///
    /// The lock is taken for BOTH the top-level execution and each cascaded
    /// child (issue #747). The outer transaction only locks the parent row. A
    /// hold placed directly on a child between an unlocked read and its scrub
    /// could otherwise be missed. The row lock here serializes the gate
    /// against `set_legal_hold`. A re-entrant lock on a row already locked
    /// by the same transaction is a no-op in Postgres.
    async fn load_erase_gate_row(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<EraseGate> {
        harvest_workflow_executions::table
            .find(exec_id.as_uuid())
            .select((
                harvest_workflow_executions::state,
                harvest_workflow_executions_ext::legal_hold_set_at,
                harvest_workflow_executions::legal_hold_until,
                harvest_workflow_executions_ext::legal_hold_reason,
            ))
            .for_update()
            .first::<(
                String,
                Option<crate::time::sql::SqlTimestamp>,
                Option<crate::time::sql::SqlTimestamp>,
                Option<String>,
            )>(conn)
            .await
            .optional()
            .map_err(database_error)?
            .map(|(state, set_at, until, reason)| EraseGate {
                state,
                legal_hold_set_at: set_at.map(crate::time::sql::SqlTimestamp::to_jiff),
                legal_hold_until: until.map(crate::time::sql::SqlTimestamp::to_jiff),
                legal_hold_reason: reason,
            })
            .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
    }

    /// Scrub the frozen payload copies of one execution, keyed only on
    /// `workflow_exec_id`, and return `(deliveries_scrubbed, dead_letters_scrubbed)`.
    ///
    /// The execution-exists path (`scrub_execution_node`) and the summary-only
    /// path (`erase_summary_only_node`) share it. So a summarized execution
    /// whose live row is already gone still has its lingering callback PII
    /// erased (issue #752). Two independent copies of the workflow's own
    /// `result`/`error` can survive after retention:
    ///
    /// * `harvest_completion_deliveries.payload`, the frozen
    ///   `CompletionEnvelope` (issue #605 / PR #921). Retention leaves
    ///   non-`DELIVERED` deliveries in place. A still-`PENDING`/`INFLIGHT`/
    ///   `FAILED` delivery could still be `POST`ed to the external receiver, or
    ///   redriven by an operator, after the erase. Only `payload` is
    ///   tombstoned. `state`/`attempt`/`next_attempt_at`/`last_status` are
    ///   untouched, so delivery scheduling is unaffected. A pending delivery
    ///   simply posts the tombstone marker, not the real data.
    /// * `harvest_dead_letters.input` of every `task_type`. A `CALLBACK` row
    ///   is a second, independent copy that the callback-delivery scanner
    ///   writes on retry exhaustion (issue #921). A workflow or activity row
    ///   copies the input of a task that failed for good. A history cap
    ///   writes one when it fails the run. Only `input` is tombstoned. The
    ///   error text, the attempts and the triage tags stay, as the delivery
    ///   scheduling does.
    async fn scrub_payload_copies(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<(usize, usize)> {
        let tombstone = erasure_tombstone();
        let completion_deliveries_scrubbed = diesel::update(
            harvest_completion_deliveries::table
                .filter(harvest_completion_deliveries::workflow_exec_id.eq(exec_id.as_uuid())),
        )
        .set(harvest_completion_deliveries::payload.eq(&tombstone))
        .execute(conn)
        .await
        .map_err(database_error)?;

        let dead_letters_scrubbed = diesel::update(
            harvest_dead_letters::table
                .filter(harvest_dead_letters::workflow_exec_id.eq(Some(exec_id.as_uuid()))),
        )
        .set(harvest_dead_letters::input.eq(&tombstone))
        .execute(conn)
        .await
        .map_err(database_error)?;

        Ok((completion_deliveries_scrubbed, dead_letters_scrubbed))
    }

    /// The row count of `drop_trigger_starts`.
    #[derive(diesel::QueryableByName)]
    struct DroppedStarts {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }

    /// Delete each waiting completion-trigger start of `exec_id` from the
    /// outbox. Returns the number of rows deleted.
    ///
    /// A full quota at the target keeps a start in the outbox. Its
    /// `target_input` holds a copy of the source output, so an erasure must
    /// not leave it. The erasure deletes the row and does not tombstone it.
    /// A tombstone would start the target with the tombstone as its input,
    /// and that input never met the target schema. Rerun, reset, fork and
    /// redrive refuse an erased input for the same reason.
    ///
    /// Every row of the source goes. The row does not record its input
    /// mapping, so a static input cannot be told apart from a copy of the
    /// output. So a static start that waits when its source is erased never
    /// starts.
    ///
    /// The fires row of each deleted pair records `source_erased`. A
    /// resolved outcome keeps a re-evaluation from a second start. It also
    /// keeps the backup verify scan from a false lost relay. A fire that
    /// resolved before keeps its outcome.
    ///
    /// The `DELETE` blocks and never skips a locked row. A relay claim
    /// locks its row and skips a row that another claim holds. So the
    /// erasure waits for a relay that holds the claim. A relay that started or blocked the target deleted
    /// the row, and the erasure then finds none. A relay that backed off on
    /// a full quota keeps the row, and the erasure deletes it. A claim after
    /// the erasure finds no row and starts nothing, whatever input its
    /// caller holds in memory. This transaction holds the source run row.
    /// The relay never locks that terminal row, so the wait cannot close a
    /// lock cycle.
    async fn drop_trigger_starts(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<usize> {
        let dropped = diesel::sql_query(
            "WITH dropped AS ( \
                 DELETE FROM harvest_completion_trigger_outbox \
                 WHERE source_exec_id = $1 \
                 RETURNING trigger_id \
             ), resolved AS ( \
                 UPDATE harvest_completion_trigger_fires f SET outcome = $2 \
                 FROM (SELECT DISTINCT trigger_id FROM dropped) d \
                 WHERE f.source_exec_id = $1 AND f.trigger_id = d.trigger_id \
                   AND f.outcome IS NULL \
                 RETURNING 1 \
             ) \
             SELECT count(*) AS n FROM dropped",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::Text, _>(crate::completion_trigger::OUTCOME_SOURCE_ERASED)
        .get_result::<DroppedStarts>(conn)
        .await
        .map_err(database_error)?;
        Ok(usize::try_from(dropped.n).unwrap_or(usize::MAX))
    }

    /// Tombstone the input, the heartbeat checkpoint and the output of each
    /// task row of `exec_id`. Returns the number of rows that changed.
    ///
    /// A task row keeps the three columns after the run ends. An activity
    /// task holds the activity result in `output`. The workflow task holds a
    /// copy of the run output there. The terminal-task sweep deletes the row
    /// later, and never when that sweep is off. So the erasure tombstones the
    /// three columns in its own transaction. A NULL checkpoint or output stays
    /// NULL. The error text of the task stays, as it does on the execution
    /// row.
    ///
    /// A stored-result reference in `output` takes the tombstone too, as the
    /// execution output does. The run is terminal, so no reader follows it.
    ///
    /// The last filter skips a row that holds the tombstone already. So a
    /// second erasure writes no row. The keyed index of `workflow_exec_id`
    /// serves the update, and the run is terminal, so no claim waits on it.
    async fn scrub_task_rows(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<usize> {
        diesel::sql_query(
            "UPDATE harvest_task_queue \
             SET input = $2, \
                 heartbeat_details = CASE WHEN heartbeat_details IS NULL THEN NULL ELSE $2 END, \
                 output = CASE WHEN output IS NULL THEN NULL ELSE $2 END \
             WHERE workflow_exec_id = $1 \
               AND (input IS DISTINCT FROM $2 \
                    OR (heartbeat_details IS NOT NULL AND heartbeat_details IS DISTINCT FROM $2) \
                    OR (output IS NOT NULL AND output IS DISTINCT FROM $2))",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::Jsonb, _>(erasure_tombstone())
        .execute(conn)
        .await
        .map_err(database_error)
    }

    /// Destroy the write ledger digest key of the node `exec_id` (issue
    /// #3075). Returns `true` when a live key was deleted.
    ///
    /// Each ledger digest is an HMAC under this key (R29). With the key
    /// gone, nobody can test a guess against an old digest. A marker with no
    /// key material stays, so a later attempt adds no fresh key.
    ///
    /// No ledger row changes. A delivered record cannot be recalled, and the
    /// keyed chain shows a changed row as a break. So the chain still
    /// verifies after the erasure. A run with no key gets the marker too.
    /// Erasure has no ledger config, so it cannot tell whether the run
    /// opted in.
    async fn destroy_write_ledger_key(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<bool> {
        Ok(crate::write_ledger::pg::destroy_key(conn, exec_id).await?)
    }

    /// Delete every write ledger key row of `exec_id`, whose run row is
    /// gone, and leave no marker (issue #3075).
    ///
    /// Returns `true` when a live key was deleted.
    async fn drop_write_ledger_keys(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<bool> {
        Ok(crate::write_ledger::pg::delete_keys_of_run(conn, exec_id).await?)
    }

    /// The failures of each erasure hook on the node `exec_id`, as erase
    /// failures of that node (issue #3047).
    async fn hook_failures(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<Vec<EraseFailure>> {
        let reasons = super::hook::run_hooks(conn, exec_id).await?;
        Ok(reasons
            .into_iter()
            .map(|reason| EraseFailure {
                execution_id: exec_id.to_string(),
                reason,
            })
            .collect())
    }

    // ── Trigger targets ──────────────────────────────────────────────────────

    /// One fires row, as `started_trigger_fires` reads it.
    #[derive(diesel::QueryableByName)]
    struct FireRow {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        trigger_id: Uuid,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
        target_shard: Option<i32>,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        target_workflow_name: Option<String>,
    }

    /// The fires of the run `exec_id` that can have a started target, in
    /// fire order. A fire that names no target type is a failure.
    ///
    /// A NULL outcome is a started fire. The outcome `source_erased` can
    /// hide one too. A relay commits its target first, then deletes the
    /// outbox row in another transaction. A failure between the two leaves
    /// a stale row, and `drop_trigger_starts` marks its fire. So the read
    /// takes both outcomes, and a key with no run erases nothing. Every
    /// other outcome started no target.
    ///
    /// A row from before the target columns has no target type. The read
    /// then takes the type of the trigger row, as backup verify does. The
    /// primary key prefix serves the read, and the trigger primary key
    /// serves the join.
    async fn started_trigger_fires(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<Vec<Result<StartedFire, EraseFailure>>> {
        let rows = diesel::sql_query(
            "SELECT f.trigger_id, f.target_shard, \
                    COALESCE(f.target_workflow_name, t.target_workflow_name) \
                      AS target_workflow_name \
             FROM harvest_completion_trigger_fires f \
             LEFT JOIN harvest_completion_triggers t ON t.id = f.trigger_id \
             WHERE f.source_exec_id = $1 AND (f.outcome IS NULL OR f.outcome = $2) \
             ORDER BY f.fired_at, f.trigger_id",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::Text, _>(crate::completion_trigger::OUTCOME_SOURCE_ERASED)
        .load::<FireRow>(conn)
        .await
        .map_err(database_error)?;
        Ok(rows
            .into_iter()
            .map(|row| {
                StartedFire::named(
                    exec_id,
                    row.trigger_id,
                    row.target_shard,
                    row.target_workflow_name,
                )
            })
            .collect())
    }

    /// The shard and the tenant of one run row.
    #[derive(diesel::QueryableByName)]
    struct ScopeRow {
        #[diesel(sql_type = diesel::sql_types::Integer)]
        shard_id: i32,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        tenant: Option<String>,
    }

    /// The shard and the tenant of the run row `exec_id`, or `None` when
    /// the row is gone.
    async fn load_trigger_scope(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<Option<(i32, Option<String>)>> {
        Ok(diesel::sql_query(
            "SELECT shard_id, tenant FROM harvest_workflow_executions WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .get_result::<ScopeRow>(conn)
        .await
        .optional()
        .map_err(database_error)?
        .map(|row| (row.shard_id, row.tenant)))
    }

    /// The shard of one summary row.
    #[derive(diesel::QueryableByName)]
    struct ShardRow {
        #[diesel(sql_type = diesel::sql_types::Integer)]
        shard_id: i32,
    }

    /// The shard of the summary row `exec_id`, or `None` when it is gone.
    async fn load_summary_shard(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<Option<i32>> {
        Ok(diesel::sql_query(
            "SELECT shard_id FROM harvest_execution_summaries WHERE execution_id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .get_result::<ShardRow>(conn)
        .await
        .optional()
        .map_err(database_error)?
        .map(|row| row.shard_id))
    }

    /// One run of a target key, as `trigger_key_runs` reads it.
    #[derive(diesel::QueryableByName)]
    struct KeyRunRow {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        id: Uuid,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        tenant: Option<String>,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        start_source: Option<String>,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        start_source_ref: Option<String>,
    }

    /// Every run row of the key `(workflow_name, workflow_id)`, oldest
    /// first.
    ///
    /// The read is raw SQL, because `start_source_ref` is in the extension
    /// declaration of the table. The `(workflow_name, workflow_id)` index
    /// serves it.
    async fn trigger_key_runs(
        conn: &mut AsyncPgConnection,
        workflow_name: &str,
        workflow_id: &str,
    ) -> HarvestResult<Vec<KeyRun>> {
        let rows = diesel::sql_query(
            "SELECT id, tenant, start_source, start_source_ref \
             FROM harvest_workflow_executions \
             WHERE workflow_name = $1 AND workflow_id = $2 \
             ORDER BY started_at, id",
        )
        .bind::<diesel::sql_types::Text, _>(workflow_name)
        .bind::<diesel::sql_types::Text, _>(workflow_id)
        .load::<KeyRunRow>(conn)
        .await
        .map_err(database_error)?;
        Ok(rows
            .into_iter()
            .map(|row| KeyRun {
                execution_id: row.id,
                tenant: row.tenant,
                start_source: row.start_source,
                start_source_ref: row.start_source_ref,
            })
            .collect())
    }

    /// One summary id of a target key.
    #[derive(diesel::QueryableByName)]
    struct SummaryIdRow {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        execution_id: Uuid,
    }

    /// The id of every summary row of the key `(workflow_name,
    /// workflow_id)`, oldest first.
    ///
    /// The `idx_harvest_execution_summaries_wfid` index serves it.
    async fn trigger_key_summaries(
        conn: &mut AsyncPgConnection,
        workflow_name: &str,
        workflow_id: &str,
    ) -> HarvestResult<Vec<Uuid>> {
        let rows = diesel::sql_query(
            "SELECT execution_id FROM harvest_execution_summaries \
             WHERE workflow_id = $1 AND workflow_name = $2 \
             ORDER BY completed_at, execution_id",
        )
        .bind::<diesel::sql_types::Text, _>(workflow_id)
        .bind::<diesel::sql_types::Text, _>(workflow_name)
        .load::<SummaryIdRow>(conn)
        .await
        .map_err(database_error)?;
        Ok(rows.into_iter().map(|row| row.execution_id).collect())
    }

    /// Erase each run of one target key that lives on `conn`.
    ///
    /// Returns the cascade of that key and `true` when the key has a run or
    /// a summary on `conn` in the tenant scope. A key with runs but no
    /// tenant scope adds the failure of [`TargetKey::unscoped`].
    ///
    /// Each target runs in its own nested transaction, which is a
    /// savepoint. An error rolls back only the writes of that target. It
    /// becomes a failure of that target, and the source erasure goes on.
    async fn erase_targets_on(
        conn: &mut AsyncPgConnection,
        key: &TargetKey<'_>,
        now: Timestamp,
        visited: &mut HashSet<Uuid>,
        pool: Option<&ShardedDbPool>,
    ) -> HarvestResult<(TriggerTargetCascade, bool)> {
        let name = key.workflow_name();
        let runs = trigger_key_runs(conn, name, &key.workflow_id).await?;
        let summaries = trigger_key_summaries(conn, name, &key.workflow_id).await?;
        let candidates = key.candidates(&runs, &summaries);
        let mut cascade = TriggerTargetCascade::default();
        cascade.failures.extend(key.unscoped(&runs));
        for id in &candidates {
            // A target is erased once. The set also stops a cycle of
            // triggers, and a target that is also a child.
            if !visited.insert(*id) {
                continue;
            }
            let target = ExecutionId::from_uuid(*id);
            let result = Box::pin(conn.transaction::<_, HarvestError, _>(async |savepoint| {
                resolve_node(savepoint, target, now, visited, pool).await
            }))
            .await;
            cascade.record(key.fire.trigger_id, *id, result.map_err(|e| e.to_string()));
        }
        Ok((cascade, !candidates.is_empty()))
    }

    /// Erase each completion-trigger target that the run `source` started.
    ///
    /// A started fire names the target type and the target shard. The
    /// target key is `completion-trigger-{trigger}-{source}`. Each run of
    /// that key in `tenant` takes the gates and the cascade of a child. So a
    /// target that is not terminal or held is a skip. A target that fired a
    /// trigger of its own is a source too. The `visited` set of the child
    /// cascade stops a cycle.
    ///
    /// The local pass reads `conn`. A target that the fires row places on
    /// another shard is then erased there, in its own transaction, through
    /// `pool`. A target that is out of reach is a failure that names the
    /// source.
    ///
    /// # Lock order
    ///
    /// Per node, the erasure takes these locks in this order:
    ///
    /// 1. The node row `FOR UPDATE`, through the gate.
    /// 2. The outbox rows of the node, through `drop_trigger_starts`.
    /// 3. Each child row `FOR UPDATE`.
    /// 4. Each target row `FOR UPDATE`.
    ///
    /// The cascade reads the fires rows after `drop_trigger_starts`. A
    /// relay that held the claim has committed its target already, so that
    /// target is visible. A start that the erasure deleted can still have a
    /// target from a relay that failed after its commit. So the cascade
    /// probes the key of that fire too.
    ///
    /// A target always starts after the terminal commit of its source. The
    /// relay locks only the outbox row and inserts the target. A decision
    /// of a target never touches its source. So no writer takes a source
    /// row while it holds a target row, and the order cannot close a cycle.
    ///
    /// A target on another shard commits in its own transaction before the
    /// source does. A source failure after that leaves the target erased.
    /// The erasure is idempotent, so a retry repairs it.
    async fn cascade_trigger_targets(
        conn: &mut AsyncPgConnection,
        source: ExecutionId,
        tenant: TargetTenant,
        own_shard: Option<i32>,
        now: Timestamp,
        visited: &mut HashSet<Uuid>,
        pool: Option<&ShardedDbPool>,
    ) -> HarvestResult<TriggerTargetCascade> {
        let mut cascade = TriggerTargetCascade::default();
        for fire in started_trigger_fires(conn, source).await? {
            let fire = match fire {
                Ok(fire) => fire,
                Err(failure) => {
                    cascade.failures.push(failure);
                    continue;
                }
            };
            let key = TargetKey::new(source, &fire, &tenant);
            let (local, found_local) = erase_targets_on(conn, &key, now, visited, pool).await?;
            cascade.extend(local);
            let Some(shard) = target_shard_elsewhere(own_shard, &fire) else {
                continue;
            };
            let unreached = |why: &str| key.unreached(shard, why);
            let Some(pool) = pool else {
                if !found_local {
                    cascade
                        .failures
                        .push(unreached("this erase call was given no ShardedDbPool"));
                }
                continue;
            };
            // The local pass has read the database of an aliased shard.
            if same_database(pool, own_shard, source, shard) {
                continue;
            }
            let mut target_conn = match checkout_bounded(pool, shard).await {
                Ok(target_conn) => target_conn,
                Err(e) => {
                    cascade.failures.push(unreached(&e.to_string()));
                    continue;
                }
            };
            let remote = Box::pin(target_conn.transaction::<_, HarvestError, _>(
                async |target_conn| {
                    erase_targets_on(target_conn, &key, now, visited, Some(pool))
                        .await
                        .map(|(remote, _)| remote)
                },
            ))
            .await;
            match remote {
                Ok(remote) => cascade.extend(remote),
                Err(e) => cascade.failures.push(unreached(&e.to_string())),
            }
        }
        Ok(cascade)
    }

    /// Scrub a single execution node's own data (events, row columns, signals,
    /// task rows, completion deliveries, dead letters, waiting trigger
    /// starts) and cascade to its children. Does NOT check the terminal/hold
    /// gate — the caller (`erase_top_level` for the top node,
    /// `cascade_children` for a child) has already gated. `summary_scrubbed` is left `false`; the caller sets it.
    async fn scrub_execution_node(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        now: Timestamp,
        visited: &mut HashSet<Uuid>,
        pool: Option<&ShardedDbPool>,
    ) -> HarvestResult<EraseOutcome> {
        // Issue #3047: each erasure hook reads the history before the
        // tombstone. A copy that a hook cannot delete is a failure.
        let hooked = hook_failures(conn, exec_id).await?;
        // ── Scrub events, execution row, signals ──────────────────────────────
        let (events_scrubbed, fields_tombstoned) = scrub_events(conn, exec_id).await?;
        let tombstone = erasure_tombstone();
        diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
            .set((
                harvest_workflow_executions::input.eq(&tombstone),
                harvest_workflow_executions::output.eq(Some(&tombstone)),
                SetExt(harvest_workflow_executions_ext::memo.eq(Some(&tombstone))),
                harvest_workflow_executions::search_attrs.eq(Some(&tombstone)),
                SetExt(
                    harvest_workflow_executions_ext::context_headers.eq(None::<serde_json::Value>),
                ),
            ))
            .execute(conn)
            .await
            .map_err(database_error)?;
        let signals_scrubbed = diesel::update(
            harvest_signals::table.filter(harvest_signals::workflow_exec_id.eq(exec_id.as_uuid())),
        )
        .set(harvest_signals::payload.eq(&tombstone))
        .execute(conn)
        .await
        .map_err(database_error)?;
        scrub_task_rows(conn, exec_id).await?;
        // Issue #2258: send the owner of the run an evict wake after the
        // commit. Its disk cache then purges any copy that a missed purge left.
        crate::notify::notify_owner(conn, exec_id.as_uuid(), true).await?;

        // Durable per-execution workflow logs (issue #790). Author-emitted log
        // messages are free-form text that can carry personal data, so a
        // payload erasure must remove them too.
        let logs_deleted = crate::store::delete_workflow_logs(conn, exec_id).await?;
        // Durable stream chunks (issue #1974) are author output too.
        let stream_chunks_deleted = crate::store::delete_stream_chunks(conn, exec_id).await?;
        // The cost ledger (issue #1996) names the run and its models
        // (issue #2267).
        let ledger_rows_deleted = crate::store::delete_llm_ledger(conn, exec_id).await?;
        // Issue #3075: destroy the write ledger digest key of the run.
        destroy_write_ledger_key(conn, exec_id).await?;
        // A kept local result holds the output of a body.
        crate::worker::kept_local::durable::forget_run(conn, exec_id).await?;
        // The entity state projection (issue #2259) copies the snapshot
        // payloads of this run.
        let entity_states_scrubbed =
            crate::entity_state::erase_for_execution(conn, exec_id).await?;

        // Completion-callback PII and dead letters, keyed only on
        // `workflow_exec_id`. So it applies whether or not a live execution row
        // exists (issue #752). The summary-only path must scrub these too.
        // Retention deliberately leaves non-DELIVERED deliveries and CALLBACK
        // DLQ rows behind.
        let (completion_deliveries_scrubbed, dead_letters_scrubbed) =
            scrub_payload_copies(conn, exec_id).await?;
        // A waiting completion-trigger start copies the output of the run.
        let trigger_outbox_rows_deleted = drop_trigger_starts(conn, exec_id).await?;

        // The shard of the row is where the run lives now. A rebalance moves
        // it away from the shard that its id encodes.
        let (own_shard, tenant) = load_trigger_scope(conn, exec_id)
            .await?
            .map_or((None, TargetTenant::Unknown), |(shard, tenant)| {
                (Some(shard), TargetTenant::Known(tenant))
            });

        // ── Cascade to child executions, child summaries, AND cross-shard children ──
        let (children, skipped_children, mut failures) =
            cascade_children(conn, exec_id, own_shard, now, visited, pool).await?;
        failures.splice(0..0, hooked);

        // ── Cascade to the completion-trigger targets of the run ──────────────
        let targets =
            cascade_trigger_targets(conn, exec_id, tenant, own_shard, now, visited, pool).await?;

        let mut outcome = EraseOutcome {
            execution_id: exec_id.to_string(),
            events_scrubbed,
            fields_tombstoned,
            execution_row_scrubbed: true,
            // Set by the caller (`erase_workflow_payloads`) after this returns,
            // which scrubs the matching summary in the same transaction.
            summary_scrubbed: false,
            signals_scrubbed,
            logs_deleted,
            stream_chunks_deleted,
            ledger_rows_deleted,
            entity_states_scrubbed,
            completion_deliveries_scrubbed,
            dead_letters_scrubbed,
            trigger_outbox_rows_deleted,
            children,
            skipped_children,
            failures,
            trigger_targets: Vec::new(),
            skipped_trigger_targets: Vec::new(),
            prior_residences: Vec::new(),
            retired_residences: Vec::new(),
        };
        targets.attach(&mut outcome);
        Ok(outcome)
    }
}

#[cfg(feature = "db")]
pub use db::{
    erase_execution_summary, erase_workflow_payloads, erase_workflow_payloads_all_residences,
    erase_workflow_payloads_with_pool,
};

// ── Unit tests ────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn sql_literal_list_quotes_each_state_in_order() {
        assert_eq!(sql_literal_list(&["A", "B"]), "'A', 'B'");
        assert_eq!(sql_literal_list(&[]), "");
    }

    #[test]
    fn render_states_replaces_every_placeholder() {
        let sql = render_states("x IN ({states}) OR y IN ({states})", &["A", "B"]);
        assert_eq!(sql, "x IN ('A', 'B') OR y IN ('A', 'B')");
    }

    #[test]
    fn states_without_migrated_equal_terminal_states_minus_migrated() {
        let expected: Vec<&str> = TERMINAL_STATES
            .iter()
            .copied()
            .filter(|state| *state != "MIGRATED")
            .collect();
        assert_eq!(
            TERMINAL_STATES_WITHOUT_MIGRATED, expected,
            "a new terminal state needs a decision: add it to both lists or document why not"
        );
    }

    // ── tombstone_payload_fields ──────────────────────────────────────────────

    #[test]
    fn tombstones_input_field() {
        let mut event = json!({
            "type": "WorkflowStarted",
            "data": { "input": { "user_id": 42, "email": "alice@example.com" } }
        });
        let count = tombstone_payload_fields(&mut event);
        assert_eq!(count, 1);
        assert_eq!(event["data"]["input"], erasure_tombstone());
        // structural fields untouched
        assert_eq!(event["type"], "WorkflowStarted");
    }

    #[test]
    fn tombstones_output_field() {
        let mut event = json!({
            "type": "WorkflowCompleted",
            "data": { "output": { "result": "ok" } }
        });
        let count = tombstone_payload_fields(&mut event);
        assert_eq!(count, 1);
        assert_eq!(event["data"]["output"], erasure_tombstone());
    }

    #[test]
    fn tombstones_signal_payload() {
        let mut event = json!({
            "type": "SignalReceived",
            "data": { "signal_name": "approved", "payload": { "approver": "bob" } }
        });
        let count = tombstone_payload_fields(&mut event);
        assert_eq!(count, 1);
        assert_eq!(event["data"]["payload"], erasure_tombstone());
        // non-payload fields left intact
        assert_eq!(event["data"]["signal_name"], "approved");
    }

    #[test]
    fn tombstones_all_payload_fields_present() {
        let mut event = json!({
            "type": "ActivityScheduled",
            "data": {
                "input": "secret",
                "output": "result",
                "payload": "sig",
                "details": {"key": "val"},
                "value": 99,
                "last_completion_result": "prev"
            }
        });
        let count = tombstone_payload_fields(&mut event);
        assert_eq!(count, 6);
        for key in PAYLOAD_FIELDS {
            assert_eq!(
                event["data"][key],
                erasure_tombstone(),
                "field '{key}' not tombstoned"
            );
        }
    }

    #[test]
    fn idempotent_on_already_erased_event() {
        let mut event = json!({
            "type": "WorkflowStarted",
            "data": { "input": { "_harvest_erased": true } }
        });
        let count = tombstone_payload_fields(&mut event);
        assert_eq!(
            count, 0,
            "re-running on an already-erased event must be idempotent"
        );
    }

    #[test]
    fn leaves_events_without_payload_fields_untouched() {
        let mut event = json!({
            "type": "TimerStarted",
            "data": { "timer_id": "t-1", "fires_at": "2026-06-01T00:00:00Z" }
        });
        let count = tombstone_payload_fields(&mut event);
        assert_eq!(count, 0);
        // The event is entirely unchanged
        assert_eq!(event["data"]["timer_id"], "t-1");
    }

    #[test]
    fn returns_zero_for_event_without_data_key() {
        let mut event = json!({ "type": "WorkflowStarted" });
        let count = tombstone_payload_fields(&mut event);
        assert_eq!(count, 0);
    }

    #[test]
    fn tombstone_constant_key_is_correct() {
        assert_eq!(ERASURE_TOMBSTONE_KEY, "_harvest_erased");
    }

    #[test]
    fn erasure_tombstone_shape() {
        let t = erasure_tombstone();
        assert!(t.is_object());
        assert_eq!(t[ERASURE_TOMBSTONE_KEY], true);
        assert_eq!(t.as_object().unwrap().len(), 1);
    }

    // ── is_terminal_state ─────────────────────────────────────────────────────

    fn gate(state: &str, reason: Option<&str>, until: Option<jiff::Timestamp>) -> EraseGate {
        EraseGate {
            state: state.to_string(),
            legal_hold_set_at: reason.map(|_| jiff::Timestamp::UNIX_EPOCH),
            legal_hold_until: until,
            legal_hold_reason: reason.filter(|r| !r.is_empty()).map(str::to_string),
        }
    }

    #[test]
    fn the_gate_refuses_a_live_run_then_a_held_run() {
        let now = jiff::Timestamp::now();
        assert_eq!(
            gate("RUNNING", Some("case"), None)
                .refusal(&"e1", now)
                .as_deref(),
            Some(
                "workflow execution e1 is not in a terminal state (current state: RUNNING); \
                 payload erasure is only permitted for terminal executions"
            )
        );
        assert_eq!(
            gate("COMPLETED", Some(""), None)
                .refusal(&"e1", now)
                .as_deref(),
            Some(
                "workflow execution e1 is under legal hold (reason: no reason recorded); \
                 payload erasure rejected until the hold is released"
            )
        );
        assert_eq!(gate("COMPLETED", None, None).refusal(&"e1", now), None);
        let expired = gate("COMPLETED", Some("case"), Some(jiff::Timestamp::UNIX_EPOCH));
        assert_eq!(expired.refusal(&"e1", now), None);
    }

    #[test]
    fn the_gate_skips_a_live_child_and_a_held_child() {
        let now = jiff::Timestamp::now();
        let live = gate("RUNNING", None, None).child_skip(&"c1", now).unwrap();
        assert_eq!((live.state.as_str(), live.reason), ("RUNNING", None));
        let held = gate("COMPLETED", Some("subpoena"), None)
            .child_skip(&"c1", now)
            .unwrap();
        assert_eq!(held.reason.as_deref(), Some("legal hold (subpoena)"));
        assert!(
            gate("COMPLETED", None, None)
                .child_skip(&"c1", now)
                .is_none()
        );
    }

    #[test]
    fn terminal_states_accepted() {
        for state in &[
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "CONTINUED_AS_NEW",
            "TERMINATED",
        ] {
            assert!(
                is_terminal_state(state),
                "expected '{state}' to be terminal"
            );
        }
    }

    #[test]
    fn non_terminal_states_rejected() {
        for state in &["RUNNING", "PAUSED", "SUSPENDED", "PENDING", ""] {
            assert!(
                !is_terminal_state(state),
                "expected '{state}' to be non-terminal"
            );
        }
    }

    // ── is_tombstone ──────────────────────────────────────────────────────────

    #[test]
    fn detects_tombstone_value() {
        assert!(is_tombstone(&erasure_tombstone()));
    }

    #[test]
    fn does_not_treat_other_objects_as_tombstones() {
        assert!(!is_tombstone(&json!({ "key": "value" })));
        assert!(!is_tombstone(&json!({ "_harvest_erased": false })));
        assert!(!is_tombstone(
            &json!({ "_harvest_erased": true, "extra": 1 })
        ));
        assert!(!is_tombstone(&json!("string")));
        assert!(!is_tombstone(&json!(null)));
    }

    // ── execution_input_is_erased (issue #612 O(1) row check) ─────────────────

    #[test]
    fn detects_erased_execution_row_input() {
        // Production tombstones the row's `input` column to exactly this shape.
        assert!(execution_input_is_erased(&erasure_tombstone()));
    }

    #[test]
    fn does_not_flag_a_clean_execution_row_input() {
        assert!(!execution_input_is_erased(
            &json!({ "user_id": 42, "email": "alice@example.com" })
        ));
        assert!(!execution_input_is_erased(&json!(null)));
        assert!(!execution_input_is_erased(&json!("plain string input")));
        // A nested-but-not-top-level tombstone is NOT an erased row: the row
        // check keys off the top-level column value only.
        assert!(!execution_input_is_erased(
            &json!({ "nested": { "_harvest_erased": true } })
        ));
    }

    // ── EraseOutcome serde ────────────────────────────────────────────────────

    #[test]
    fn erase_outcome_serialises_without_optional_vecs() {
        let outcome = EraseOutcome {
            execution_id: "exec-1".into(),
            events_scrubbed: 5,
            fields_tombstoned: 7,
            execution_row_scrubbed: true,
            summary_scrubbed: false,
            signals_scrubbed: 2,
            logs_deleted: 4,
            stream_chunks_deleted: 6,
            ledger_rows_deleted: 9,
            entity_states_scrubbed: 8,
            completion_deliveries_scrubbed: 3,
            dead_letters_scrubbed: 1,
            trigger_outbox_rows_deleted: 2,
            children: vec![],
            skipped_children: vec![],
            failures: vec![],
            trigger_targets: vec![],
            skipped_trigger_targets: vec![],
            prior_residences: vec![],
            retired_residences: vec![],
        };
        let v = serde_json::to_value(&outcome).unwrap();
        // empty vecs are omitted
        assert!(v.get("children").is_none());
        assert!(v.get("skipped_children").is_none());
        assert!(v.get("failures").is_none());
        assert!(v.get("trigger_targets").is_none());
        assert!(v.get("skipped_trigger_targets").is_none());
        assert_eq!(v["events_scrubbed"], 5);
        assert_eq!(v["execution_row_scrubbed"], true);
        // A false summary_scrubbed is omitted (issue #752).
        assert!(v.get("summary_scrubbed").is_none());
        // Durable workflow logs deleted by the erase (issue #790).
        assert_eq!(v["logs_deleted"], 4);
        assert_eq!(v["stream_chunks_deleted"], 6);
        assert_eq!(v["ledger_rows_deleted"], 9);
        assert_eq!(v["entity_states_scrubbed"], 8);
        assert_eq!(v["trigger_outbox_rows_deleted"], 2);
        // An older server sends no count, which reads as zero.
        let mut older = v;
        older
            .as_object_mut()
            .expect("an object")
            .remove("trigger_outbox_rows_deleted");
        let read: EraseOutcome = serde_json::from_value(older).expect("an older outcome reads");
        assert_eq!(read.trigger_outbox_rows_deleted, 0);
    }

    // ── summary scrub value (issue #752) ──────────────────────────────────────

    #[test]
    fn summary_scrub_uses_the_shared_erasure_tombstone() {
        // The summary `result`/`search_attrs` are tombstoned with the SAME
        // canonical tombstone as the execution-row erase, so a downstream
        // reader detects an erased summary field identically.
        let t = erasure_tombstone();
        assert!(execution_input_is_erased(&t));
    }

    #[test]
    fn summary_scrubbed_true_serialises() {
        let outcome = EraseOutcome {
            execution_id: "exec-2".into(),
            events_scrubbed: 0,
            fields_tombstoned: 0,
            execution_row_scrubbed: false,
            summary_scrubbed: true,
            signals_scrubbed: 0,
            logs_deleted: 0,
            stream_chunks_deleted: 0,
            ledger_rows_deleted: 0,
            entity_states_scrubbed: 0,
            completion_deliveries_scrubbed: 0,
            dead_letters_scrubbed: 0,
            trigger_outbox_rows_deleted: 0,
            children: vec![],
            skipped_children: vec![],
            failures: vec![],
            trigger_targets: vec![],
            skipped_trigger_targets: vec![],
            prior_residences: vec![],
            retired_residences: vec![],
        };
        let v = serde_json::to_value(&outcome).unwrap();
        assert_eq!(v["summary_scrubbed"], true);
        assert_eq!(v["execution_row_scrubbed"], false);
        assert!(v.get("trigger_targets").is_none());
        assert!(v.get("skipped_trigger_targets").is_none());
    }

    // ── Trigger targets ───────────────────────────────────────────────────────

    fn empty_outcome(exec: &str) -> EraseOutcome {
        EraseOutcome {
            execution_id: exec.into(),
            events_scrubbed: 0,
            fields_tombstoned: 0,
            execution_row_scrubbed: true,
            summary_scrubbed: false,
            signals_scrubbed: 0,
            logs_deleted: 0,
            stream_chunks_deleted: 0,
            ledger_rows_deleted: 0,
            entity_states_scrubbed: 0,
            completion_deliveries_scrubbed: 0,
            dead_letters_scrubbed: 0,
            trigger_outbox_rows_deleted: 0,
            children: vec![],
            skipped_children: vec![],
            failures: vec![],
            trigger_targets: vec![],
            skipped_trigger_targets: vec![],
            prior_residences: vec![],
            retired_residences: vec![],
        }
    }

    /// A run of a target key. A linked run names `source` as its start.
    fn key_run(tenant: Option<&str>, linked_to: Option<crate::types::ExecutionId>) -> KeyRun {
        KeyRun {
            execution_id: uuid::Uuid::new_v4(),
            tenant: tenant.map(str::to_string),
            start_source: linked_to.map(|_| "completion_trigger".to_string()),
            start_source_ref: linked_to.map(|source| source.to_string()),
        }
    }

    #[test]
    fn candidates_keep_only_the_source_tenant() {
        let source = crate::types::ExecutionId::new();
        let acme = key_run(Some("acme"), Some(source));
        let globex = key_run(Some("globex"), None);
        let untenanted = key_run(None, None);
        let runs = [acme.clone(), globex, untenanted];
        let got = trigger_target_candidates(
            source,
            &TargetTenant::Known(Some("acme".to_string())),
            &runs,
            &[],
        );
        assert_eq!(got, vec![acme.execution_id]);
    }

    #[test]
    fn candidates_of_an_unknown_tenant_follow_the_linked_run() {
        let source = crate::types::ExecutionId::new();
        let linked = key_run(Some("acme"), Some(source));
        let successor = key_run(Some("acme"), None);
        let foreign = key_run(Some("globex"), None);
        let summary = uuid::Uuid::new_v4();
        let runs = [linked.clone(), successor.clone(), foreign.clone()];
        let got = trigger_target_candidates(source, &TargetTenant::Unknown, &runs, &[summary]);
        assert_eq!(
            got,
            vec![linked.execution_id, successor.execution_id, summary],
            "the linked run names the tenant"
        );

        let got = trigger_target_candidates(
            source,
            &TargetTenant::Unknown,
            &[successor, foreign],
            &[summary],
        );
        assert_eq!(got, vec![summary], "no linked run keeps only the summaries");
    }

    #[test]
    fn a_key_with_runs_but_no_tenant_scope_is_a_failure() {
        let source = crate::types::ExecutionId::new();
        let fire = StartedFire {
            trigger_id: uuid::Uuid::new_v4(),
            target_workflow_name: "target".to_string(),
            target_shard: None,
        };
        let unknown = TargetTenant::Unknown;
        let key = TargetKey::new(source, &fire, &unknown);
        let successor = key_run(Some("acme"), None);

        let failure = key
            .unscoped(std::slice::from_ref(&successor))
            .expect("no linked run gives no scope");
        assert_eq!(failure.execution_id, source.to_string());
        assert!(failure.reason.contains(&key.workflow_id), "{failure:?}");
        assert!(
            !failure.reason.contains(&successor.execution_id.to_string()),
            "{failure:?}"
        );

        assert!(
            key.unscoped(&[]).is_none(),
            "a key with no run is no failure"
        );
        let linked = key_run(Some("acme"), Some(source));
        assert!(
            key.unscoped(&[linked, successor.clone()]).is_none(),
            "a linked run gives the scope"
        );
        let known = TargetTenant::Known(None);
        let key = TargetKey::new(source, &fire, &known);
        assert!(
            key.unscoped(&[successor]).is_none(),
            "a known tenant scopes"
        );
    }

    #[test]
    fn a_fire_that_names_no_target_type_is_a_failure() {
        let source = crate::types::ExecutionId::new();
        let trigger = uuid::Uuid::new_v4();

        let fire = StartedFire::named(source, trigger, Some(2), Some("target".to_string()))
            .expect("a named fire");
        assert_eq!(fire.target_workflow_name, "target");
        assert_eq!(fire.target_shard, Some(2));

        let failure = StartedFire::named(source, trigger, None, None).expect_err("no type");
        assert_eq!(failure.execution_id, source.to_string());
        let key = crate::completion_trigger::target_workflow_id(trigger, source);
        assert!(failure.reason.contains(&key), "{failure:?}");
    }

    #[test]
    fn candidates_dedupe_a_summary_that_is_also_a_run() {
        let source = crate::types::ExecutionId::new();
        let run = key_run(None, Some(source));
        let other = uuid::Uuid::new_v4();
        let got = trigger_target_candidates(
            source,
            &TargetTenant::Known(None),
            std::slice::from_ref(&run),
            &[run.execution_id, other],
        );
        assert_eq!(got, vec![run.execution_id, other]);
    }

    /// A child that the history names, with no relay row left, is a remote
    /// child on the shard that its id encodes.
    #[test]
    fn remote_children_keep_a_delivered_child_from_the_history() {
        let own = crate::types::ShardId::new(0);
        let local = crate::types::ExecutionId::new_for_shard(own);
        let delivered = crate::types::ExecutionId::new_for_shard(crate::types::ShardId::new(1));
        let pending = crate::types::ExecutionId::new_for_shard(crate::types::ShardId::new(2));
        let found = remote_children(
            &[(pending, 2, true)],
            &[local, delivered, pending],
            own,
            |child| child == local,
        );
        assert_eq!(
            found,
            vec![
                RemoteChild {
                    child: pending,
                    target_shard: 2,
                    pending_start: true,
                },
                RemoteChild {
                    child: delivered,
                    target_shard: 1,
                    pending_start: false,
                },
            ]
        );
    }

    /// A child that the store of the parent holds is never remote, even
    /// when its id encodes another shard.
    #[test]
    fn remote_children_skip_each_local_child() {
        let own = crate::types::ShardId::new(0);
        let aliased = crate::types::ExecutionId::new_for_shard(crate::types::ShardId::new(1));
        assert_eq!(
            remote_children(&[(aliased, 1, false)], &[aliased], own, |child| child
                == aliased),
            Vec::new()
        );
    }

    /// A remote child that its store does not hold is a skip only while
    /// the relay waits to create it.
    #[test]
    fn a_missing_remote_child_is_a_skip_only_while_it_waits_for_its_start() {
        let child = crate::types::ExecutionId::new_for_shard(crate::types::ShardId::new(1));
        let waiting = RemoteChild {
            child,
            target_shard: 1,
            pending_start: true,
        };
        let skipped = waiting.resolve(TargetResolution::Gone);
        assert_eq!(skipped.skipped.len(), 1);
        assert_eq!(skipped.skipped[0].state, RELAY_PENDING_START);
        let delivered = RemoteChild {
            pending_start: false,
            ..waiting
        };
        assert!(delivered.resolve(TargetResolution::Gone).is_empty());
        assert!(
            waiting
                .unreached("down")
                .reason
                .starts_with("child is on shard 1; down")
        );
    }

    /// The relay copy of a spec goes after an erasure, and after a started
    /// child that its store no longer holds. A waiting or skipped child
    /// keeps it.
    #[test]
    fn the_relay_spec_goes_only_when_the_child_is_erased_or_purged() {
        assert!(relay_spec_scrub(true, false, RELAY_PENDING_START));
        assert!(relay_spec_scrub(true, false, RELAY_STARTED));
        assert!(relay_spec_scrub(false, true, RELAY_STARTED));
        assert!(!relay_spec_scrub(false, true, RELAY_PENDING_START));
        assert!(!relay_spec_scrub(false, false, RELAY_STARTED));
    }

    /// A plain spec keeps its shape, and an encoded spec becomes the
    /// tombstone whole.
    #[test]
    fn a_child_spec_loses_its_input_and_its_headers() {
        let mut plain = json!({
            "input": {"secret": 1},
            "context_headers": {"x-user": "alice"},
            "attempt": 1,
        });
        tombstone_child_spec(&mut plain);
        assert_eq!(
            plain,
            json!({
                "input": erasure_tombstone(),
                "context_headers": null,
                "attempt": 1,
            })
        );
        let mut encoded = json!({
            crate::payload_codec::CODEC_ENVELOPE_KEY: {"codec_id": "aes", "data": "c2VjcmV0"}
        });
        assert!(crate::payload_codec::is_codec_envelope(&encoded));
        tombstone_child_spec(&mut encoded);
        assert_eq!(encoded, erasure_tombstone());
    }

    /// A child that a history names belongs to the erased run only when its
    /// row names that run, or when no row is left.
    #[test]
    fn a_named_child_belongs_only_to_the_parent_that_its_row_names() {
        let parent = crate::types::ExecutionId::new();
        let source = crate::types::ExecutionId::new();
        assert!(named_child_belongs(StoredParent::NoRow, parent));
        assert!(named_child_belongs(StoredParent::Row(Some(parent)), parent));
        assert!(!named_child_belongs(
            StoredParent::Row(Some(source)),
            parent
        ));
        assert!(!named_child_belongs(StoredParent::Row(None), parent));
    }

    /// A child that its store erased answers `erased`. An empty cascade
    /// answers `gone`.
    #[test]
    fn the_relay_answer_reads_the_cascade_of_the_child() {
        let child = crate::types::ExecutionId::new().to_string();
        assert_eq!(ChildCascade::default().relay_answer(&child), (false, true));
        let erased = ChildCascade {
            children: vec![empty_outcome(&child)],
            ..ChildCascade::default()
        };
        assert_eq!(erased.relay_answer(&child), (true, false));
    }

    #[test]
    fn target_shard_elsewhere_only_for_another_known_shard() {
        let fire = |shard: Option<i32>| StartedFire {
            trigger_id: uuid::Uuid::new_v4(),
            target_workflow_name: "target".to_string(),
            target_shard: shard,
        };
        assert_eq!(target_shard_elsewhere(Some(0), &fire(Some(1))), Some(1));
        assert_eq!(target_shard_elsewhere(Some(1), &fire(Some(1))), None);
        assert_eq!(target_shard_elsewhere(None, &fire(Some(1))), None);
        assert_eq!(target_shard_elsewhere(Some(0), &fire(None)), None);
    }

    #[test]
    fn node_mut_finds_a_nested_trigger_target() {
        let mut child = empty_outcome("child");
        child.trigger_targets.push(ErasedTriggerTarget {
            trigger_id: "t2".to_string(),
            outcome: empty_outcome("deep"),
        });
        let mut root = empty_outcome("root");
        root.trigger_targets.push(ErasedTriggerTarget {
            trigger_id: "t1".to_string(),
            outcome: empty_outcome("target"),
        });
        root.children.push(child);

        assert_eq!(
            root.node_mut("root").map(|node| node.execution_id.clone()),
            Some("root".to_string())
        );
        assert_eq!(
            root.node_mut("target")
                .map(|node| node.execution_id.clone()),
            Some("target".to_string())
        );
        let deep = root.node_mut("deep").expect("a target under a child");
        deep.events_scrubbed = 3;
        assert_eq!(
            root.children[0].trigger_targets[0].outcome.events_scrubbed,
            3
        );
        assert!(root.node_mut("missing").is_none());
    }

    #[test]
    fn erase_outcome_serialises_trigger_targets() {
        let mut outcome = empty_outcome("source");
        outcome.trigger_targets.push(ErasedTriggerTarget {
            trigger_id: "t1".to_string(),
            outcome: empty_outcome("target"),
        });
        outcome.skipped_trigger_targets.push(SkippedTriggerTarget {
            trigger_id: "t2".to_string(),
            execution_id: "live".to_string(),
            state: "RUNNING".to_string(),
            reason: None,
        });
        let v = serde_json::to_value(&outcome).unwrap();
        assert_eq!(v["trigger_targets"][0]["trigger_id"], "t1");
        assert_eq!(v["trigger_targets"][0]["outcome"]["execution_id"], "target");
        assert_eq!(v["skipped_trigger_targets"][0]["execution_id"], "live");
        assert_eq!(v["skipped_trigger_targets"][0]["state"], "RUNNING");
        assert!(v["skipped_trigger_targets"][0].get("reason").is_none());

        let mut older = serde_json::to_value(empty_outcome("old")).unwrap();
        let object = older.as_object_mut().expect("an object");
        object.remove("trigger_targets");
        object.remove("skipped_trigger_targets");
        let read: EraseOutcome = serde_json::from_value(older).expect("an older outcome reads");
        assert!(read.trigger_targets.is_empty());
        assert!(read.skipped_trigger_targets.is_empty());
    }
}
