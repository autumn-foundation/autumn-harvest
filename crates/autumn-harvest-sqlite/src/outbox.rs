//! The outbox of the external requests that wait for an outcome.
//!
//! Postgres keeps `harvest_external_outbox_pending`, one row for each
//! external signal, cancel or await request that has no outcome yet. A
//! trigger on `harvest_events` writes it, and the outbox sweeps read it.
//! This backend keeps the same table and the same trigger rules.
//!
//! - A request event adds a row, unless its run already holds an outcome
//!   with the same id. A request with no id adds nothing.
//! - An outcome event deletes the rows of its run with the same id.
//!
//! One file needs no relay: the caller transaction resolves each request.
//! In slot mode a request to a run in another file stays pending. The
//! plugin relay reads the pending rows, delivers each request in the target
//! file, and appends the outcome in the caller file. The table is a
//! candidate set, not an authority. Each resolve checks the row again in
//! its own transaction.

use autumn_harvest::error::HarvestResult;
use autumn_harvest::payload_codec::{PayloadCodecs, is_codec_envelope};
use autumn_harvest::types::{
    ExternalAwaitId, ExternalCancelId, ExternalSignalId, ExternalTarget, ParentClosePolicy,
};
use autumn_harvest::{ExecutionId, WorkflowEvent};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

/// The table, its indexes and the two projection triggers. Each statement
/// is idempotent, so each open runs it.
///
/// The correlation id of a request or an outcome is the first of
/// `signal_id`, `cancel_id` and `await_id` that the event holds. Each event
/// holds one of them only. The type of the request names the kind, so a
/// signal id never resolves a cancel row.
const TABLE: &str = "
CREATE TABLE IF NOT EXISTS harvest_external_outbox_pending (
    exec_id        TEXT    NOT NULL,
    seq            INTEGER NOT NULL,
    request_type   TEXT    NOT NULL CHECK (request_type IN (
        'ExternalSignalRequested', 'ExternalCancelRequested', 'ExternalAwaitRequested')),
    correlation_id TEXT    NOT NULL,
    requested_at   INTEGER NOT NULL,
    PRIMARY KEY (exec_id, seq)
);
CREATE INDEX IF NOT EXISTS harvest_external_outbox_claim_idx
    ON harvest_external_outbox_pending (requested_at, exec_id, seq);
CREATE INDEX IF NOT EXISTS harvest_external_outbox_resolve_idx
    ON harvest_external_outbox_pending (exec_id, request_type, correlation_id);
";

/// The correlation id of the event in the column `c`.
macro_rules! correlation_of {
    ($c:literal) => {
        concat!(
            "COALESCE(json_extract(",
            $c,
            ", '$.data.signal_id'), json_extract(",
            $c,
            ", '$.data.cancel_id'), json_extract(",
            $c,
            ", '$.data.await_id'))"
        )
    };
}

/// The request type that the outcome event in the column `c` resolves.
macro_rules! request_of {
    ($c:literal) => {
        concat!(
            "CASE json_extract(",
            $c,
            ", '$.type') \
             WHEN 'ExternalSignalDelivered' THEN 'ExternalSignalRequested' \
             WHEN 'ExternalSignalFailed' THEN 'ExternalSignalRequested' \
             WHEN 'ExternalCancelDelivered' THEN 'ExternalCancelRequested' \
             WHEN 'ExternalCancelFailed' THEN 'ExternalCancelRequested' \
             WHEN 'ExternalAwaitResolved' THEN 'ExternalAwaitRequested' \
             WHEN 'ExternalAwaitFailed' THEN 'ExternalAwaitRequested' END"
        )
    };
}

/// A test that is false when the text of the event in the column `c` starts
/// with a type that is not external.
///
/// The serializer writes the type first, and only an external type starts
/// with `E`. So most appends stop here and parse no JSON. A text that starts
/// in another way, or with an escape, passes, and the next term reads its
/// type. The test never decides that an event is external.
macro_rules! may_be_external {
    ($c:literal) => {
        concat!($c, " NOT GLOB '{\"type\":\"[^E\\]*'")
    };
}

/// Whether the event in the column `c` is an outcome event.
///
/// `request_of` gives a request type for an outcome type only. An `IN` over
/// the six types would build a temporary B-tree on each append.
macro_rules! is_outcome {
    ($c:literal) => {
        concat!(
            may_be_external!($c),
            " AND ",
            request_of!($c),
            " IS NOT NULL"
        )
    };
}

/// Whether the event in the column `c` is a request event. It is a `CASE`
/// for the reason that `is_outcome` gives.
macro_rules! is_request {
    ($c:literal) => {
        concat!(
            may_be_external!($c),
            " AND CASE json_extract(",
            $c,
            ", '$.type') \
             WHEN 'ExternalSignalRequested' THEN 1 \
             WHEN 'ExternalCancelRequested' THEN 1 \
             WHEN 'ExternalAwaitRequested' THEN 1 END IS NOT NULL"
        )
    };
}

/// Whether the run `run` holds an outcome of the request type `kind` with
/// the correlation id `id`.
///
/// The outcome terms are the `WHERE` of `OUTCOME_INDEX`, and the id term is
/// its key. So the lookup seeks the index on the run and the id. It reads
/// no other event of the run.
macro_rules! outcome_exists {
    ($run:expr, $kind:expr, $id:expr) => {
        concat!(
            "EXISTS (SELECT 1 FROM harvest_events AS o WHERE o.exec_id = ",
            $run,
            " AND ",
            is_outcome!("o.event_json"),
            " AND ",
            request_of!("o.event_json"),
            " = ",
            $kind,
            " AND ",
            correlation_of!("o.event_json"),
            " = ",
            $id,
            ")"
        )
    };
}

/// The index of the outcome events, by run and correlation id.
///
/// Each request append looks for an earlier outcome of the same request.
/// Without this index the lookup reads each event of the run, so the work
/// grows with the history. The Postgres twins are the three resolved
/// indexes of `harvest_events`. The index holds the outcome rows only, so
/// the other appends do not pay for it.
///
/// The key and the `WHERE` use the macros of `outcome_exists`. The planner
/// uses an index expression only for the same expression in a query. So
/// the two must not drift.
///
/// [`install`] replaces the index and the triggers of an older file
/// together, so the lookup and the index hold the same expressions.
const OUTCOME_INDEX: &str = concat!(
    "CREATE INDEX IF NOT EXISTS harvest_events_external_outcome_idx \
     ON harvest_events (exec_id, ",
    correlation_of!("event_json"),
    ") WHERE ",
    is_outcome!("event_json"),
    ";"
);

/// The objects of `OUTCOME_INDEX` and `TRIGGERS`, by kind and name.
const EVENT_OBJECTS: [(&str, &str); 3] = [
    ("index", "harvest_events_external_outcome_idx"),
    ("trigger", "harvest_external_outbox_request_trg"),
    ("trigger", "harvest_external_outbox_resolve_trg"),
];

/// The two projection triggers.
const TRIGGERS: &str = concat!(
    "CREATE TRIGGER IF NOT EXISTS harvest_external_outbox_request_trg \
     AFTER INSERT ON harvest_events \
     WHEN ",
    is_request!("NEW.event_json"),
    " BEGIN \
     INSERT OR IGNORE INTO harvest_external_outbox_pending \
     (exec_id, seq, request_type, correlation_id, requested_at) \
     SELECT NEW.exec_id, NEW.seq, json_extract(NEW.event_json, '$.type'), r.id, NEW.recorded_at \
     FROM (SELECT ",
    correlation_of!("NEW.event_json"),
    " AS id) AS r \
     WHERE r.id IS NOT NULL AND NOT ",
    outcome_exists!(
        "NEW.exec_id",
        "json_extract(NEW.event_json, '$.type')",
        "r.id"
    ),
    "; END; \
     CREATE TRIGGER IF NOT EXISTS harvest_external_outbox_resolve_trg \
     AFTER INSERT ON harvest_events \
     WHEN ",
    is_outcome!("NEW.event_json"),
    " BEGIN \
     DELETE FROM harvest_external_outbox_pending \
     WHERE exec_id = NEW.exec_id AND request_type = ",
    request_of!("NEW.event_json"),
    " AND correlation_id = ",
    correlation_of!("NEW.event_json"),
    "; END;"
);

/// The backfill of a file that had no table: each request with no outcome.
const BACKFILL: &str = concat!(
    "INSERT OR IGNORE INTO harvest_external_outbox_pending \
     (exec_id, seq, request_type, correlation_id, requested_at) \
     SELECT q.exec_id, q.seq, json_extract(q.event_json, '$.type'), ",
    correlation_of!("q.event_json"),
    ", q.recorded_at FROM harvest_events AS q \
     WHERE ",
    is_request!("q.event_json"),
    " AND ",
    correlation_of!("q.event_json"),
    " IS NOT NULL AND NOT ",
    outcome_exists!(
        "q.exec_id",
        "json_extract(q.event_json, '$.type')",
        correlation_of!("q.event_json")
    )
);

/// One external request that waits for its outcome in the caller file.
#[derive(Debug, Clone)]
pub struct ExternalRequest {
    /// The caller run.
    pub caller: ExecutionId,
    /// The `seq` of the request event in the caller history.
    pub seq: i64,
    /// When the caller recorded the request, in epoch microseconds.
    pub requested_at_us: i64,
    /// What the caller asks for.
    pub kind: ExternalRequestKind,
}

/// What an [`ExternalRequest`] asks for. Each variant carries the fields of
/// its request event.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ExternalRequestKind {
    /// `ExternalSignalRequested`.
    Signal {
        /// The correlation id.
        signal_id: ExternalSignalId,
        /// The run to signal.
        target: ExternalTarget,
        /// The signal name.
        signal_name: String,
        /// The signal payload.
        payload: Value,
        /// The dedup key of the caller, if any.
        idempotency_key: Option<String>,
    },
    /// `ExternalCancelRequested`.
    Cancel {
        /// The correlation id.
        cancel_id: ExternalCancelId,
        /// The run to cancel.
        target: ExternalTarget,
    },
    /// `ExternalAwaitRequested`.
    Await {
        /// The correlation id.
        await_id: ExternalAwaitId,
        /// The run to await.
        target: ExecutionId,
    },
}

impl ExternalRequest {
    /// The request that `event`, the event of `row`, records. `None` for
    /// another event type.
    #[must_use]
    pub fn from_event(row: PendingRow, event: WorkflowEvent) -> Option<Self> {
        let kind = match event {
            WorkflowEvent::ExternalSignalRequested {
                signal_id,
                target,
                signal_name,
                payload,
                idempotency_key,
            } => ExternalRequestKind::Signal {
                signal_id,
                target,
                signal_name,
                payload,
                idempotency_key,
            },
            WorkflowEvent::ExternalCancelRequested { cancel_id, target } => {
                ExternalRequestKind::Cancel { cancel_id, target }
            }
            WorkflowEvent::ExternalAwaitRequested { await_id, target } => {
                ExternalRequestKind::Await { await_id, target }
            }
            _ => return None,
        };
        Some(Self {
            caller: row.caller,
            seq: row.seq,
            requested_at_us: row.requested_at_us,
            kind,
        })
    }

    /// The delivery id of the request. The caller history fixes it: the
    /// caller run and the `seq` of the request event. So a retry of the
    /// same request has the same id.
    #[must_use]
    pub fn delivery_id(&self) -> String {
        format!("relay:{}:{}", self.caller, self.seq)
    }

    /// The key that dedups a signal delivery in the target file.
    ///
    /// A keyed signal uses its own key, so the key dedups across the chain
    /// of its target, as on Postgres. An empty key is no key. Without a key,
    /// the delivery id dedups a retry against the same target run.
    #[must_use]
    pub fn signal_dedup_key(&self) -> Option<String> {
        match &self.kind {
            ExternalRequestKind::Signal {
                idempotency_key, ..
            } => Some(
                idempotency_key
                    .clone()
                    .filter(|key| !key.is_empty())
                    .unwrap_or_else(|| self.delivery_id()),
            ),
            _ => None,
        }
    }

    /// The `target_unknown` outcome of the request.
    #[must_use]
    pub fn target_unknown(&self) -> WorkflowEvent {
        match &self.kind {
            ExternalRequestKind::Signal { signal_id, .. } => WorkflowEvent::ExternalSignalFailed {
                signal_id: *signal_id,
                reason_code: "target_unknown".to_owned(),
            },
            ExternalRequestKind::Cancel { cancel_id, .. } => WorkflowEvent::ExternalCancelFailed {
                cancel_id: *cancel_id,
                reason_code: "target_unknown".to_owned(),
            },
            ExternalRequestKind::Await { await_id, .. } => WorkflowEvent::ExternalAwaitFailed {
                await_id: *await_id,
                reason_code: "target_unknown".to_owned(),
                message: None,
                error_type: None,
                details: None,
                non_retryable: None,
            },
        }
    }

    /// Whether `outcome` is an outcome event of this request.
    #[must_use]
    pub fn is_outcome(&self, outcome: &WorkflowEvent) -> bool {
        match (&self.kind, outcome) {
            (
                ExternalRequestKind::Signal { signal_id, .. },
                WorkflowEvent::ExternalSignalDelivered { signal_id: id }
                | WorkflowEvent::ExternalSignalFailed { signal_id: id, .. },
            ) => id == signal_id,
            (
                ExternalRequestKind::Cancel { cancel_id, .. },
                WorkflowEvent::ExternalCancelDelivered { cancel_id: id }
                | WorkflowEvent::ExternalCancelFailed { cancel_id: id, .. },
            ) => id == cancel_id,
            (
                ExternalRequestKind::Await { await_id, .. },
                WorkflowEvent::ExternalAwaitResolved { await_id: id, .. }
                | WorkflowEvent::ExternalAwaitFailed { await_id: id, .. },
            ) => id == await_id,
            _ => false,
        }
    }
}

/// What the target file answers to a signal delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SignalAnswer {
    /// The target staged the signal, or already held its dedup key.
    Delivered,
    /// The target refused the signal. The text is the reason code, such as
    /// `target_terminal` or `not_running`.
    Failed(String),
    /// This file holds no run with the id.
    NotFound,
}

/// What the target file answers to a cancel delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CancelAnswer {
    /// The cancel ended a live run.
    Cancelled,
    /// The run had already ended. The cancel is a no-op success.
    AlreadyTerminal,
    /// This file holds no run with the id.
    NotFound,
}

/// What the target file answers to an await.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AwaitAnswer {
    /// The current run of the target is still live.
    Pending,
    /// The outcome event of the await.
    Outcome(WorkflowEvent),
    /// This file holds no run with the id.
    NotFound,
    /// The chain of the target continued into a run that this file does not
    /// hold. Ask the file of that run.
    Moved(ExecutionId),
}

/// One write that the inbox of the control database carries to the file
/// of its target, when another process or host drives that file.
///
/// The relay posts it. The driver of the target file applies it with
/// [`SqliteRuntime::apply_inbox`](crate::SqliteRuntime::apply_inbox). The
/// fields are those of the target-side calls of the relay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
#[non_exhaustive]
pub enum InboxOp {
    /// A signal delivery. See
    /// [`SqliteRuntime::deliver_external_signal`](crate::SqliteRuntime::deliver_external_signal).
    Signal {
        /// The run to signal.
        target: ExecutionId,
        /// A `(workflow_name, workflow_id)` key resolved the target.
        by_id: bool,
        /// The signal name.
        signal_name: String,
        /// The signal payload.
        payload: Value,
        /// The key that dedups the delivery in the target file.
        key: String,
    },
    /// A cancel delivery. See
    /// [`SqliteRuntime::cancel_external_target`](crate::SqliteRuntime::cancel_external_target).
    Cancel {
        /// The run to cancel.
        target: ExecutionId,
    },
    /// A read of the outcome of an await. See
    /// [`SqliteRuntime::external_await_answer`](crate::SqliteRuntime::external_await_answer).
    Await {
        /// The correlation id of the await.
        await_id: ExternalAwaitId,
        /// The run to read.
        target: ExecutionId,
    },
    /// The start of a child whose parent lives in another file. The child
    /// id dedups it. The file of the child need not exist yet: the owner
    /// creates it.
    StartChild {
        /// The child run to create.
        target: ExecutionId,
        /// The parent run, in another file.
        parent: ExecutionId,
        /// The workflow type of the child.
        workflow_name: String,
        /// `None` for an awaited child, the policy of a detached one.
        #[serde(default)]
        parent_close_policy: Option<ParentClosePolicy>,
        /// The run config that the parent resolved.
        spec: Box<crate::cross_slot_child::CrossSlotChildSpec>,
        /// The reason of a cancel that came before the start.
        #[serde(default)]
        cancel_reason: Option<String>,
    },
    /// A read of a child whose parent lives in another file. The answer
    /// of a live child is not final.
    ObserveChild {
        /// The child run to read.
        target: ExecutionId,
    },
    /// A parent-side cancel of a child in this file.
    CancelChild {
        /// The child run to cancel.
        target: ExecutionId,
        /// The cancel reason.
        reason: String,
    },
    /// The parent-close cascade of a detached child in this file.
    CascadeChild {
        /// The detached child run.
        target: ExecutionId,
        /// The parent-close policy of the child.
        policy: ParentClosePolicy,
    },
}

impl InboxOp {
    /// The outcome of the op in a file that holds no run with the id.
    #[must_use]
    pub const fn not_found(&self) -> InboxOutcome {
        match self {
            Self::Signal { .. } => InboxOutcome::Signal(SignalAnswer::NotFound),
            Self::Cancel { .. } => InboxOutcome::Cancel(CancelAnswer::NotFound),
            Self::Await { .. } => InboxOutcome::Await(AwaitAnswer::NotFound),
            Self::StartChild { .. }
            | Self::ObserveChild { .. }
            | Self::CancelChild { .. }
            | Self::CascadeChild { .. } => InboxOutcome::Child(ChildAnswer::NotFound),
        }
    }

    /// Whether the op creates the file of its target when the file does
    /// not exist. Only a child start does.
    #[must_use]
    pub const fn creates_file(&self) -> bool {
        matches!(self, Self::StartChild { .. })
    }

    /// The run that the op names.
    #[must_use]
    pub const fn target(&self) -> ExecutionId {
        match self {
            Self::Signal { target, .. }
            | Self::Cancel { target }
            | Self::Await { target, .. }
            | Self::StartChild { target, .. }
            | Self::ObserveChild { target }
            | Self::CancelChild { target, .. }
            | Self::CascadeChild { target, .. } => *target,
        }
    }

    /// Tombstone each payload field that the JSON form `op` of an op holds.
    /// Returns how many fields changed.
    ///
    /// A signal holds its payload. A child start holds the input and the
    /// context headers of the child in its spec. The tag, the target, the
    /// names and the keys stay, so the op still parses. A re-apply after a
    /// takeover then delivers the tombstone.
    pub fn erase_json(op: &mut Value) -> usize {
        Self::visit_json(op, &mut erase_field).unwrap_or_default()
    }

    /// Call `visit` on each payload field that the JSON form `op` of an op
    /// holds, as [`erase_json`](Self::erase_json) reads them. Returns how
    /// many fields `visit` changed.
    ///
    /// A field that is missing, `null` or a tombstone gets no call.
    ///
    /// # Errors
    ///
    /// Returns the first error of `visit`.
    pub fn visit_json(op: &mut Value, visit: &mut FieldVisit<'_>) -> HarvestResult<usize> {
        match op.get("op").and_then(Value::as_str) {
            Some("signal") => visit_fields(op, &["payload"], InboxField::Event, visit),
            Some("start_child") => match op.get_mut("spec") {
                Some(spec) => Ok(visit_fields(spec, &["input"], InboxField::Event, visit)?
                    + visit_fields(spec, &["context_headers"], InboxField::Event, visit)?),
                None => Ok(0),
            },
            _ => Ok(0),
        }
    }
}

impl InboxOp {
    /// The JSON text of this op, each payload field sealed under `codecs`
    /// by the rule of [`visit_json`](Self::visit_json).
    ///
    /// # Errors
    ///
    /// Returns the codec error when a field does not encode.
    pub fn sealed_json(&self, codecs: &PayloadCodecs) -> HarvestResult<String> {
        let mut value = serde_json::to_value(self)?;
        Self::visit_json(&mut value, &mut |kind, field| {
            seal_field(codecs, kind, field)
        })?;
        Ok(serde_json::to_string(&value)?)
    }

    /// The op of the stored JSON text `text`, each sealed field opened
    /// under `codecs`. A row of an older build holds clear fields, and they
    /// stay as they are.
    ///
    /// # Errors
    ///
    /// Returns the codec error when a field does not decode, or the error of
    /// a text that holds no op.
    pub fn open_json(codecs: &PayloadCodecs, text: &str) -> HarvestResult<Self> {
        let mut value: Value = serde_json::from_str(text)?;
        Self::visit_json(&mut value, &mut |kind, field| {
            open_field(codecs, kind, field)
        })?;
        Ok(serde_json::from_value(value)?)
    }
}

/// How the store of a run keeps one payload field of an inbox row.
///
/// The seal of a row follows the rule of the field, as the market rows do.
/// So the control database never holds a payload that the file of the run
/// encodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum InboxField {
    /// A value that the file keeps in an event, such as a signal payload or
    /// an output. The active codec always encodes it.
    Event,
    /// A value that the file keeps in a codec column, such as a memo. It
    /// follows the column switch of the codecs.
    Column,
    /// The context headers of a start. They follow the column switch. An
    /// erasure clears them, as it clears the headers column of a run.
    Headers,
    /// A value that the file keeps in clear, such as the search attributes
    /// of a start. An erasure still tombstones it.
    Clear,
}

/// A call on one payload field of an inbox row. It returns whether it
/// changed the field.
pub type FieldVisit<'a> = dyn FnMut(InboxField, &mut Value) -> HarvestResult<bool> + 'a;

/// Call `visit` on each field of `keys` in the object `value`, as a field
/// of the kind `kind`. Returns how many fields `visit` changed.
///
/// A field that is missing, `null` or a tombstone gets no call.
///
/// # Errors
///
/// Returns the first error of `visit`.
pub fn visit_fields(
    value: &mut Value,
    keys: &[&str],
    kind: InboxField,
    visit: &mut FieldVisit<'_>,
) -> HarvestResult<usize> {
    let Some(object) = value.as_object_mut() else {
        return Ok(0);
    };
    let mut changed = 0;
    for key in keys {
        if let Some(field) = object.get_mut(*key)
            && !field.is_null()
            && !autumn_harvest::erase::is_erasure_tombstone(field)
            && visit(kind, field)?
        {
            changed += 1;
        }
    }
    Ok(changed)
}

/// Call `visit` on the field at the JSON pointer `pointer` in `value`, as
/// [`visit_fields`] does. Returns 1 when `visit` changed it, else 0.
///
/// The pointer names one object field, as RFC 6901 writes it. A pointer
/// to a missing field, to an array item or to the root gets no call.
///
/// # Errors
///
/// Returns the error of `visit`.
pub fn visit_pointer(
    value: &mut Value,
    pointer: &str,
    kind: InboxField,
    visit: &mut FieldVisit<'_>,
) -> HarvestResult<usize> {
    let Some((parent, key)) = pointer.rsplit_once('/') else {
        return Ok(0);
    };
    let key = key.replace("~1", "/").replace("~0", "~");
    value.pointer_mut(parent).map_or(Ok(0), |parent| {
        visit_fields(parent, &[key.as_str()], kind, visit)
    })
}

/// Call `visit` on each field that the array `pointers` of `value` names,
/// as [`visit_pointer`] does, as an event field. Returns how many fields
/// `visit` changed.
///
/// A generic front write lists its own payload fields in that array. So an
/// erasure and a seal find them with no table of write kinds, also in the
/// row of a newer build.
///
/// # Errors
///
/// Returns the first error of `visit`.
pub fn visit_listed(
    value: &mut Value,
    pointers: &str,
    visit: &mut FieldVisit<'_>,
) -> HarvestResult<usize> {
    let listed: Vec<String> = value
        .get(pointers)
        .and_then(Value::as_array)
        .map(|listed| {
            listed
                .iter()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let mut changed = 0;
    for pointer in &listed {
        changed += visit_pointer(value, pointer, InboxField::Event, visit)?;
    }
    Ok(changed)
}

/// Call `visit` on each payload field of the JSON form `event` of a
/// workflow event, as an event field. Returns how many fields `visit`
/// changed.
///
/// The fields are those that
/// [`tombstone_payload_fields`](autumn_harvest::erase::tombstone_payload_fields)
/// tombstones. A `null` field gets a call too, as that tombstone covers it.
/// A tombstone gets no call.
///
/// # Errors
///
/// Returns the first error of `visit`.
pub fn visit_event(event: &mut Value, visit: &mut FieldVisit<'_>) -> HarvestResult<usize> {
    let Some(data) = event.get_mut("data").and_then(Value::as_object_mut) else {
        return Ok(0);
    };
    let mut changed = 0;
    for key in autumn_harvest::erase::PAYLOAD_FIELDS {
        if let Some(field) = data.get_mut(*key)
            && !autumn_harvest::erase::is_erasure_tombstone(field)
            && visit(InboxField::Event, field)?
        {
            changed += 1;
        }
    }
    Ok(changed)
}

/// The erasure of one field: the tombstone, or `null` for the context
/// headers. It never fails.
///
/// # Errors
///
/// None. The type fits [`FieldVisit`].
pub fn erase_field(kind: InboxField, field: &mut Value) -> HarvestResult<bool> {
    if kind == InboxField::Headers {
        let changed = !field.is_null();
        *field = Value::Null;
        return Ok(changed);
    }
    *field = autumn_harvest::erase::erasure_tombstone();
    Ok(true)
}

/// The seal of one field under `codecs`, by the rule of `kind`. A `null`
/// field and a clear field stay as they are.
///
/// # Errors
///
/// Returns the codec error when the codec cannot encode the value.
pub fn seal_field(
    codecs: &PayloadCodecs,
    kind: InboxField,
    field: &mut Value,
) -> HarvestResult<bool> {
    if field.is_null() {
        return Ok(false);
    }
    let sealed = match kind {
        InboxField::Event => codecs.encode_payload(field)?,
        InboxField::Column | InboxField::Headers => codecs.encode_column(field)?,
        InboxField::Clear => return Ok(false),
    };
    let changed = sealed != *field;
    *field = sealed;
    Ok(changed)
}

/// Undo [`seal_field`]. A value that is not an envelope stays as it is:
/// a row of an older build, or a tombstone.
///
/// # Errors
///
/// Returns the codec error when the codec cannot decode the value.
pub fn open_field(
    codecs: &PayloadCodecs,
    kind: InboxField,
    field: &mut Value,
) -> HarvestResult<bool> {
    if kind == InboxField::Clear || !is_codec_envelope(field) {
        return Ok(false);
    }
    *field = codecs.decode_payload(field)?;
    Ok(true)
}

/// Replace the field at the JSON pointer `pointer` in `value` with the
/// erasure tombstone. Returns 1 when the field changed, else 0.
///
/// The pointer names one object field, as RFC 6901 writes it. A pointer
/// to a missing field, to an array item or to the root changes nothing.
pub fn tombstone_pointer(value: &mut Value, pointer: &str) -> usize {
    visit_pointer(value, pointer, InboxField::Event, &mut erase_field).unwrap_or_default()
}

/// Tombstone each field that the array `pointers` of `value` names, as
/// [`tombstone_pointer`] does. Returns how many fields changed.
///
/// A generic front write lists its own payload fields in that array. So an
/// erasure finds them with no table of write kinds, also in the row of a
/// newer build.
pub fn tombstone_listed(value: &mut Value, pointers: &str) -> usize {
    visit_listed(value, pointers, &mut erase_field).unwrap_or_default()
}

/// Replace each field of `keys` in the object `value` with the erasure
/// tombstone. Returns how many fields changed.
///
/// A field that is missing, `null` or a tombstone already stays. So a
/// second call changes nothing.
pub fn tombstone_fields(value: &mut Value, keys: &[&str]) -> usize {
    visit_fields(value, keys, InboxField::Event, &mut erase_field).unwrap_or_default()
}

/// What the target file answers to an [`InboxOp`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "answer", content = "value", rename_all = "snake_case")]
#[non_exhaustive]
pub enum InboxOutcome {
    /// The answer to a signal.
    Signal(SignalAnswer),
    /// The answer to a cancel.
    Cancel(CancelAnswer),
    /// The answer to an await.
    Await(AwaitAnswer),
    /// The answer to a write of a front process. The plugin writes and reads
    /// the value. This crate stores it in the applied set as it is.
    Front(Value),
    /// The answer to an op on a child whose parent lives in another file.
    Child(ChildAnswer),
}

/// What the file of a child answers to an op of its parent.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ChildAnswer {
    /// The file holds the child: this start created it, or an earlier one
    /// did.
    Started,
    /// The admission of the type refused the start now. The file holds no
    /// child, and a later start tries again. Not final.
    Deferred(String),
    /// The admission of the type refuses the start for good, with this
    /// text. The file holds no child. Each later start gives the same
    /// refusal, so the parent fails with the text. Final.
    Refused(String),
    /// The child is still live. Not final.
    Live,
    /// The child is terminal.
    Settled {
        /// The terminal state of the child.
        state: String,
        /// The event that its parent records.
        event: WorkflowEvent,
    },
    /// This file holds no child with the id.
    NotFound,
}

impl InboxOutcome {
    /// Whether the outcome is final. An await of a live run is not: the
    /// inbox row stays pending, and the next sweep reads the run again.
    #[must_use]
    pub const fn is_final(&self) -> bool {
        !matches!(
            self,
            Self::Await(AwaitAnswer::Pending)
                | Self::Child(ChildAnswer::Live | ChildAnswer::Deferred(_))
        )
    }

    /// Whether the outcome is a miss: the file held no run with the id. A
    /// miss changes nothing in the file. The run can still appear later,
    /// so a second apply of the row reads the file again.
    #[must_use]
    pub const fn is_miss(&self) -> bool {
        matches!(
            self,
            Self::Signal(SignalAnswer::NotFound)
                | Self::Cancel(CancelAnswer::NotFound)
                | Self::Await(AwaitAnswer::NotFound)
                | Self::Child(ChildAnswer::NotFound)
        )
    }

    /// Tombstone each payload field that the JSON form `outcome` of an
    /// outcome holds. Returns how many fields changed.
    ///
    /// An await outcome holds the output of the target. The event type, the
    /// await id and the failure text stay, as an erasure of a stored event
    /// keeps them. So a reader still parses a final outcome.
    ///
    /// A front answer holds one payload: the output of an update, at
    /// `update.result.Ok`, or the answer of a query, at `result`. The
    /// answer of a generic front write lists its payload fields in its own
    /// `erase` array of JSON pointers. The plugin owns those shapes, and a
    /// test there pins each path. The error text of an update stays, as a
    /// failure text does.
    pub fn erase_json(outcome: &mut Value) -> usize {
        Self::visit_json(outcome, &mut erase_field).unwrap_or_default()
    }

    /// Call `visit` on each payload field that the JSON form `outcome` of
    /// an outcome holds, as [`erase_json`](Self::erase_json) reads them.
    /// Returns how many fields `visit` changed.
    ///
    /// # Errors
    ///
    /// Returns the first error of `visit`.
    pub fn visit_json(outcome: &mut Value, visit: &mut FieldVisit<'_>) -> HarvestResult<usize> {
        let event = match outcome.get("answer").and_then(Value::as_str) {
            Some("await") => "/value/outcome",
            Some("child") => "/value/settled/event",
            Some("front") => {
                let Some(value) = outcome.get_mut("value") else {
                    return Ok(0);
                };
                return match value.get("answer").and_then(Value::as_str) {
                    Some("query") => visit_fields(value, &["result"], InboxField::Event, visit),
                    Some("wrote") => visit_listed(value, "erase", visit),
                    _ => value.pointer_mut("/update/result").map_or(Ok(0), |result| {
                        visit_fields(result, &["Ok"], InboxField::Event, visit)
                    }),
                };
            }
            _ => return Ok(0),
        };
        outcome
            .pointer_mut(event)
            .map_or(Ok(0), |event| visit_event(event, visit))
    }
}

impl InboxOutcome {
    /// The JSON text of this outcome, each payload field sealed under
    /// `codecs` by the rule of [`visit_json`](Self::visit_json).
    ///
    /// An outcome with no payload field, such as a miss, gives the same text
    /// on each call. The inbox compares such a text in SQL.
    ///
    /// # Errors
    ///
    /// Returns the codec error when a field does not encode.
    pub fn sealed_json(&self, codecs: &PayloadCodecs) -> HarvestResult<String> {
        let mut value = serde_json::to_value(self)?;
        Self::visit_json(&mut value, &mut |kind, field| {
            seal_field(codecs, kind, field)
        })?;
        Ok(serde_json::to_string(&value)?)
    }

    /// The outcome of the stored JSON text `text`, each sealed field opened
    /// under `codecs`. A row of an older build holds clear fields, and they
    /// stay as they are.
    ///
    /// # Errors
    ///
    /// Returns the codec error when a field does not decode, or the error of
    /// a text that holds no outcome.
    pub fn open_json(codecs: &PayloadCodecs, text: &str) -> HarvestResult<Self> {
        let mut value: Value = serde_json::from_str(text)?;
        Self::visit_json(&mut value, &mut |kind, field| {
            open_field(codecs, kind, field)
        })?;
        Ok(serde_json::from_value(value)?)
    }
}

impl InboxOutcome {
    /// A copy of this outcome with each payload field tombstoned, as
    /// [`erase_json`](Self::erase_json) tombstones them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the outcome does not convert.
    pub fn erased(&self) -> SqliteResult<Self> {
        let mut value = serde_json::to_value(self)?;
        Self::erase_json(&mut value);
        Ok(serde_json::from_value(value)?)
    }
}

/// The stored outcome of the inbox row `id`, when this file applied it,
/// and the run whose data the outcome holds. Each sealed field opens under
/// `codecs`.
///
/// # Errors
///
/// Returns a persistence error if the read fails, or a corrupt row.
pub fn applied_row(
    conn: &Connection,
    codecs: &PayloadCodecs,
    id: &str,
) -> SqliteResult<Option<(InboxOutcome, Option<ExecutionId>)>> {
    let row: Option<(String, Option<String>)> = conn
        .prepare_cached("SELECT outcome, target FROM harvest_inbox_applied WHERE delivery_id = ?1")?
        .query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    row.map(|(json, target)| {
        let corrupt = || SqliteError::corrupt("harvest_inbox_applied");
        let outcome = InboxOutcome::open_json(codecs, &json).map_err(|error| match error {
            autumn_harvest::HarvestError::Serialization(_) => corrupt(),
            other => crate::codec::user_error(other).into(),
        })?;
        let target = target
            .map(|target| target.parse().map_err(|_| corrupt()))
            .transpose()?;
        Ok((outcome, target))
    })
    .transpose()
}

/// Record that this file applied the inbox row `id` with `outcome`, at
/// `at_ms` epoch milliseconds. `target` names the run whose data the
/// outcome holds, if any. Call it in the transaction of the apply.
///
/// Each payload field of the outcome is sealed under `codecs`, as the
/// history of the run seals it. So the applied set holds no payload that
/// the file encodes.
///
/// # Errors
///
/// Returns a persistence error if the write fails, or the codec error of a
/// field that does not encode.
pub fn record_applied(
    conn: &Connection,
    codecs: &PayloadCodecs,
    id: &str,
    outcome: &InboxOutcome,
    target: Option<ExecutionId>,
    at_ms: i64,
) -> SqliteResult<()> {
    let sealed = outcome
        .sealed_json(codecs)
        .map_err(crate::codec::user_error)?;
    conn.prepare_cached(
        "INSERT INTO harvest_inbox_applied (delivery_id, outcome, applied_at, target) \
         VALUES (?1, ?2, ?3, ?4)",
    )?
    .execute(params![
        id,
        sealed,
        at_ms,
        target.map(|target| target.to_string())
    ])?;
    Ok(())
}

/// Tombstone the payload of each applied outcome that holds data of the
/// run `exec`. Returns how many rows changed.
///
/// Each row stays. So a second apply of its inbox row still reads a final
/// outcome and changes nothing. Call it in the erase transaction.
///
/// # Errors
///
/// Returns a persistence error if a statement fails, or a corrupt outcome.
pub fn erase_applied(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    let rows: Vec<(String, String)> = conn
        .prepare_cached("SELECT delivery_id, outcome FROM harvest_inbox_applied WHERE target = ?1")?
        .query_map([exec.to_string()], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut changed = 0;
    for (id, json) in rows {
        let mut outcome: Value = serde_json::from_str(&json)
            .map_err(|_| SqliteError::corrupt("harvest_inbox_applied"))?;
        if InboxOutcome::erase_json(&mut outcome) > 0 {
            conn.prepare_cached(
                "UPDATE harvest_inbox_applied SET outcome = ?2 WHERE delivery_id = ?1",
            )?
            .execute(params![id, outcome.to_string()])?;
            changed += 1;
        }
    }
    Ok(changed)
}

/// The ids of the applied rows older than `before_ms` epoch milliseconds,
/// oldest first, at most `limit`.
///
/// # Errors
///
/// Returns a persistence error if the read fails.
pub fn applied_before(
    conn: &Connection,
    before_ms: i64,
    limit: usize,
) -> SqliteResult<Vec<String>> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    conn.prepare_cached(
        "SELECT delivery_id FROM harvest_inbox_applied WHERE applied_at < ?1 \
         ORDER BY applied_at, delivery_id LIMIT ?2",
    )?
    .query_map(params![before_ms, limit], |row| row.get(0))?
    .collect::<Result<_, _>>()
    .map_err(Into::into)
}

/// Delete the applied rows `ids`. Returns how many went.
///
/// # Errors
///
/// Returns a persistence error if a delete fails.
pub fn forget_applied(conn: &Connection, ids: &[String]) -> SqliteResult<usize> {
    let mut statement =
        conn.prepare_cached("DELETE FROM harvest_inbox_applied WHERE delivery_id = ?1")?;
    let mut deleted = 0;
    for id in ids {
        deleted += statement.execute([id])?;
    }
    Ok(deleted)
}

/// The newest ownership epoch under which this file re-applied the inbox,
/// or 0.
///
/// # Errors
///
/// Returns a persistence error if the read fails.
pub fn reapplied_epoch(conn: &Connection) -> SqliteResult<u64> {
    let epoch: Option<i64> = conn
        .prepare_cached("SELECT epoch FROM harvest_inbox_reapplied WHERE id = 1")?
        .query_row([], |row| row.get(0))
        .optional()?;
    Ok(epoch.map_or(0, |epoch| u64::try_from(epoch).unwrap_or(0)))
}

/// Record that this file re-applied the inbox under `epoch`. It never
/// lowers the stored epoch.
///
/// # Errors
///
/// Returns a persistence error if the write fails.
pub fn raise_reapplied_epoch(conn: &Connection, epoch: u64) -> SqliteResult<()> {
    let epoch = i64::try_from(epoch).unwrap_or(i64::MAX);
    conn.prepare_cached(
        "INSERT INTO harvest_inbox_reapplied (id, epoch) VALUES (1, ?1) \
         ON CONFLICT (id) DO UPDATE SET epoch = max(epoch, excluded.epoch)",
    )?
    .execute([epoch])?;
    Ok(())
}

/// Install the table, the outcome index and the triggers. A file that had
/// no table gets a row for each request with no outcome, as the Postgres
/// migration backfills. An older file gets the index on its next open.
///
/// An index or a trigger from before the prefix test parses each event on
/// each append. This function replaces it, in one transaction.
///
/// # Errors
///
/// Returns a persistence error if a statement fails.
pub fn install(conn: &Connection) -> SqliteResult<()> {
    let existed: bool = conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master \
             WHERE type = 'table' AND name = 'harvest_external_outbox_pending')",
        )?
        .query_row([], |row| row.get(0))?;
    conn.execute_batch(TABLE)?;
    crate::schema::create_or_replace(
        conn,
        &EVENT_OBJECTS,
        may_be_external!(""),
        &[OUTCOME_INDEX, TRIGGERS],
    )?;
    if !existed {
        conn.execute(BACKFILL, [])?;
    }
    Ok(())
}

/// One pending row: the request event of a `RUNNING` caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingRow {
    /// The caller run.
    pub caller: ExecutionId,
    /// The `seq` of the request event in the caller history.
    pub seq: i64,
    /// When the caller recorded the request, in epoch microseconds.
    pub requested_at_us: i64,
}

impl PendingRow {
    /// The key of the outbox order, as the queries compare it: the request
    /// time, the text of the caller id and the `seq`.
    fn order_key(&self) -> (i64, String, i64) {
        (self.requested_at_us, self.caller.to_string(), self.seq)
    }
}

/// The oldest pending rows of `RUNNING` callers, at most `limit`.
///
/// A paused caller keeps its rows, as the Postgres claim reads only
/// `RUNNING` callers.
///
/// # Errors
///
/// Returns a persistence error if the query fails.
pub fn pending(conn: &Connection, limit: usize) -> SqliteResult<Vec<PendingRow>> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut stmt = conn.prepare_cached(
        "SELECT o.exec_id, o.seq, o.requested_at FROM harvest_external_outbox_pending AS o \
         JOIN harvest_executions AS e ON e.exec_id = o.exec_id \
         WHERE e.state = 'RUNNING' \
         ORDER BY o.requested_at, o.exec_id, o.seq LIMIT ?1",
    )?;
    let rows = stmt.query_map(params![limit], pending_columns)?;
    rows.map(|row| pending_row(row?)).collect()
}

/// The pending rows of `RUNNING` callers after `after`, in the order of
/// [`pending`], at most `limit`.
///
/// # Errors
///
/// Returns a persistence error if the query fails.
pub fn pending_after(
    conn: &Connection,
    after: &PendingRow,
    limit: usize,
) -> SqliteResult<Vec<PendingRow>> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut stmt = conn.prepare_cached(
        "SELECT o.exec_id, o.seq, o.requested_at FROM harvest_external_outbox_pending AS o \
         JOIN harvest_executions AS e ON e.exec_id = o.exec_id \
         WHERE e.state = 'RUNNING' \
         AND (o.requested_at, o.exec_id, o.seq) > (?2, ?3, ?4) \
         ORDER BY o.requested_at, o.exec_id, o.seq LIMIT ?1",
    )?;
    let rows = stmt.query_map(
        params![
            limit,
            after.requested_at_us,
            after.caller.to_string(),
            after.seq
        ],
        pending_columns,
    )?;
    rows.map(|row| pending_row(row?)).collect()
}

/// The next page of at most `limit` pending rows after `cursor`.
///
/// The page resumes after the cursor. A short page then wraps to the
/// oldest rows, up to the cursor. So each pending row comes up once in each
/// cycle of pages, and a set of long-pending rows never hides a later row.
/// Each Postgres outbox sweep skips the rows that it has seen, to the same
/// end. With no cursor, the page holds the oldest rows.
///
/// # Errors
///
/// Returns a persistence error if a query fails.
pub fn pending_page(
    conn: &Connection,
    cursor: Option<&PendingRow>,
    limit: usize,
) -> SqliteResult<Vec<PendingRow>> {
    let Some(cursor) = cursor else {
        return pending(conn, limit);
    };
    let mut rows = pending_after(conn, cursor, limit)?;
    let room = limit.saturating_sub(rows.len());
    if room > 0 {
        let bound = cursor.order_key();
        let head = pending(conn, room)?;
        rows.extend(head.into_iter().take_while(|row| row.order_key() <= bound));
    }
    Ok(rows)
}

/// The columns of one pending row: the caller, the `seq` and the request
/// time.
fn pending_columns(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, i64, i64)> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

/// The pending row of the columns that [`pending_columns`] reads.
fn pending_row((caller, seq, requested_at_us): (String, i64, i64)) -> SqliteResult<PendingRow> {
    Ok(PendingRow {
        caller: caller
            .parse()
            .map_err(|_| SqliteError::corrupt("exec_id"))?,
        seq,
        requested_at_us,
    })
}

/// Whether `caller` has a pending row.
///
/// # Errors
///
/// Returns a persistence error if the query fails.
pub fn has_pending(conn: &Connection, caller: ExecutionId) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_external_outbox_pending WHERE exec_id = ?1)",
        )?
        .query_row(params![caller.to_string()], |row| row.get(0))?)
}

/// Whether the row of the request at `seq` in `caller` is still pending.
///
/// # Errors
///
/// Returns a persistence error if the query fails.
pub fn is_pending(conn: &Connection, caller: ExecutionId, seq: i64) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_external_outbox_pending \
             WHERE exec_id = ?1 AND seq = ?2)",
        )?
        .query_row(params![caller.to_string(), seq], |row| row.get(0))?)
}

/// The decoded event at `seq` in the history of `caller`, if any.
///
/// # Errors
///
/// Returns a persistence error if the query fails, or
/// [`SqliteError::Corrupt`] for an event that does not parse.
pub fn request_event(
    conn: &Connection,
    caller: ExecutionId,
    seq: i64,
) -> SqliteResult<Option<WorkflowEvent>> {
    let json: Option<String> = conn
        .prepare_cached(
            "SELECT harvest_decode_event(event_json) FROM harvest_events \
             WHERE exec_id = ?1 AND seq = ?2",
        )?
        .query_row(params![caller.to_string(), seq], |row| row.get(0))
        .optional()?;
    json.map(|json| serde_json::from_str(&json).map_err(|_| SqliteError::corrupt("event_json")))
        .transpose()
}

/// Whether a request that no file holds may fail `target_unknown` now.
///
/// It may once its age passes `grace`, as the Postgres outbox decides. A
/// run that another file creates in the window still gets the request.
#[must_use]
pub fn grace_expired(requested_at_us: i64, now_us: i64, grace: std::time::Duration) -> bool {
    let grace_us = i64::try_from(grace.as_micros()).unwrap_or(i64::MAX);
    now_us.saturating_sub(requested_at_us) > grace_us
}

#[cfg(test)]
mod tests {
    use autumn_harvest::WorkflowEvent;
    use std::time::Duration;

    use rusqlite::{Connection, StatementStatus, params};

    use autumn_harvest::ExecutionId;
    use autumn_harvest::payload_codec::PayloadCodecs;

    use super::{
        BACKFILL, InboxOp, InboxOutcome, applied_row, erase_applied, grace_expired, install,
        record_applied,
    };

    /// The outcome lookup of the request trigger, with the run in `?1`, the
    /// request type in `?2` and the correlation id in `?3`.
    const OUTCOME_LOOKUP: &str = concat!("SELECT ", outcome_exists!("?1", "?2", "?3"));

    /// A file with the event table and the outbox.
    fn outbox_file() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_events (exec_id TEXT NOT NULL, seq INTEGER NOT NULL, \
             event_json TEXT NOT NULL, recorded_at INTEGER, PRIMARY KEY (exec_id, seq));",
        )
        .unwrap();
        install(&conn).unwrap();
        conn
    }

    /// Append `count` events to `exec`. Each second event is the outcome of
    /// an earlier signal, as in a run that signals often.
    fn append_history(conn: &Connection, exec: &str, count: i64) {
        let mut stmt = conn
            .prepare(
                "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
                 VALUES (?1, ?2, ?3, 0)",
            )
            .unwrap();
        for seq in 0..count {
            let json = if seq % 2 == 0 {
                serde_json::json!({ "type": "TimerFired", "data": { "timer_id": seq } })
            } else {
                serde_json::json!({
                    "type": "ExternalSignalDelivered",
                    "data": { "signal_id": format!("old-{seq}") },
                })
            };
            stmt.execute(params![exec, seq, json.to_string()]).unwrap();
        }
    }

    /// The VM steps of one request append after `prior` events.
    fn request_steps(conn: &Connection, exec: &str, prior: i64) -> i32 {
        append_history(conn, exec, prior);
        let json = serde_json::json!({
            "type": "ExternalSignalRequested",
            "data": { "signal_id": "new" },
        });
        let mut stmt = conn
            .prepare(
                "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
                 VALUES (?1, ?2, ?3, 0)",
            )
            .unwrap();
        stmt.execute(params![exec, prior, json.to_string()])
            .unwrap();
        stmt.get_status(StatementStatus::VmStep)
    }

    /// The plan of `sql` with `args`, one detail line for each step.
    fn plan(conn: &Connection, sql: &str, args: impl rusqlite::Params) -> Vec<String> {
        conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(args, |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// Whether a step of `plan` seeks the outcome index on the run and the
    /// correlation id.
    fn seeks_the_outcome_index(plan: &[String]) -> bool {
        plan.iter().any(|detail| {
            detail.contains(
                "USING INDEX harvest_events_external_outcome_idx (exec_id=? AND <expr>=?)",
            )
        })
    }

    #[test]
    fn the_outcome_lookup_seeks_the_outcome_index() {
        let conn = outbox_file();
        let lookup = plan(
            &conn,
            OUTCOME_LOOKUP,
            params!["run", "ExternalSignalRequested", "id"],
        );
        assert!(
            seeks_the_outcome_index(&lookup),
            "the lookup scans the history of the run: {lookup:?}"
        );
        let backfill = plan(&conn, BACKFILL, []);
        assert!(
            seeks_the_outcome_index(&backfill),
            "the backfill scans the history of each run: {backfill:?}"
        );
    }

    #[test]
    fn a_request_append_does_not_read_the_whole_history() {
        let conn = outbox_file();
        let short = request_steps(&conn, "short", 2_000);
        let long = request_steps(&conn, "long", 8_000);
        let pending: i64 = conn
            .query_row(
                "SELECT count(*) FROM harvest_external_outbox_pending",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(pending, 2, "each request waits for its outcome");
        let answered = serde_json::json!({
            "type": "ExternalSignalRequested",
            "data": { "signal_id": "old-1" },
        });
        conn.execute(
            "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
             VALUES ('short', 2001, ?1, 0)",
            params![answered.to_string()],
        )
        .unwrap();
        let pending_after: i64 = conn
            .query_row(
                "SELECT count(*) FROM harvest_external_outbox_pending",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(pending_after, 2, "a request with an outcome adds no row");
        assert!(
            long < short * 2,
            "the request trigger reads the history: {short} steps after 2,000 events, \
             {long} steps after 8,000"
        );
    }

    /// Append the event text `json` to the run `exec`.
    fn append_text(conn: &Connection, exec: &str, seq: i64, json: &str) -> i32 {
        let mut stmt = conn
            .prepare(
                "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
                 VALUES (?1, ?2, ?3, 0)",
            )
            .unwrap();
        stmt.execute(params![exec, seq, json]).unwrap();
        stmt.get_status(StatementStatus::VmStep)
    }

    /// The `seq` of each pending row of `exec`.
    fn pending_seqs(conn: &Connection, exec: &str) -> Vec<i64> {
        conn.prepare(
            "SELECT seq FROM harvest_external_outbox_pending WHERE exec_id = ?1 ORDER BY seq",
        )
        .unwrap()
        .query_map([exec], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    /// The three rules built a temporary B-tree each, with six, six and
    /// three rows. The steps to fill them are most of the steps of such an
    /// append. The text comes from the serializer, so the test also fails when
    /// the type is no longer first.
    #[test]
    fn an_append_of_another_event_fills_no_temporary_table() {
        let conn = outbox_file();
        let other = serde_json::to_string(&WorkflowEvent::TimerFired {
            timer_id: autumn_harvest::types::TimerId::new("t"),
        })
        .unwrap();
        let with_rules = append_text(&conn, "run", 0, &other);
        conn.execute_batch(
            "DROP TRIGGER harvest_external_outbox_request_trg; \
             DROP TRIGGER harvest_external_outbox_resolve_trg; \
             DROP INDEX harvest_events_external_outcome_idx;",
        )
        .unwrap();
        let without_rules = append_text(&conn, "run", 1, &other);
        assert!(
            with_rules - without_rules <= 40,
            "the rules cost {with_rules} - {without_rules} steps"
        );
    }

    /// The prefix test is a shortcut for the text that the serializer writes.
    /// Each other spelling of the same event must project in the same way.
    #[test]
    fn each_spelling_of_an_external_event_projects() {
        let conn = outbox_file();
        for (kind, outcomes, key) in [
            ("Signal", ["Delivered", "Failed"], "signal_id"),
            ("Cancel", ["Delivered", "Failed"], "cancel_id"),
            ("Await", ["Resolved", "Failed"], "await_id"),
        ] {
            for outcome in outcomes {
                let texts = |event: &str| {
                    let (first, rest) = event.split_at(1);
                    let escape = format!("\\u{:04x}{rest}", first.as_bytes()[0]);
                    [
                        format!(r#"{{"type":"{event}","data":{{"{key}":"a"}}}}"#),
                        format!(r#"{{"data":{{"{key}":"a"}},"type":"{event}"}}"#),
                        format!(r#"{{ "type" : "{event}", "data": {{"{key}":"a"}} }}"#),
                        format!(r#"{{"type":"{escape}","data":{{"{key}":"a"}}}}"#),
                    ]
                };
                let requests = texts(&format!("External{kind}Requested"));
                let results = texts(&format!("External{kind}{outcome}"));
                for (n, (request, result)) in requests.iter().zip(&results).enumerate() {
                    let run = format!("{kind}-{outcome}-{n}");
                    append_text(&conn, &run, 0, request);
                    assert_eq!(pending_seqs(&conn, &run), [0], "{request}");
                    append_text(&conn, &run, 1, result);
                    assert!(pending_seqs(&conn, &run).is_empty(), "{result}");
                    append_text(&conn, &run, 2, request);
                    assert!(
                        pending_seqs(&conn, &run).is_empty(),
                        "the index holds no {result}"
                    );
                }
            }
        }
    }

    /// A file of an older build holds the rules with no prefix test. The
    /// next open replaces them, keeps the pending rows, and keeps the lookup
    /// on the index.
    #[test]
    fn an_open_replaces_the_rules_of_an_older_file() {
        let conn = outbox_file();
        let request = r#"{"type":"ExternalSignalRequested","data":{"signal_id":"a"}}"#;
        append_text(&conn, "run", 0, request);
        conn.execute_batch(
            "DROP TRIGGER harvest_external_outbox_request_trg; \
             DROP TRIGGER harvest_external_outbox_resolve_trg; \
             DROP INDEX harvest_events_external_outcome_idx; \
             CREATE INDEX harvest_events_external_outcome_idx ON harvest_events (exec_id) \
             WHERE json_extract(event_json, '$.type') IN ('a', 'b', 'c'); \
             CREATE TRIGGER harvest_external_outbox_request_trg AFTER INSERT ON harvest_events \
             BEGIN SELECT RAISE(ABORT, 'old request rule'); END; \
             CREATE TRIGGER harvest_external_outbox_resolve_trg AFTER INSERT ON harvest_events \
             BEGIN SELECT RAISE(ABORT, 'old outcome rule'); END;",
        )
        .unwrap();
        install(&conn).unwrap();
        assert_eq!(pending_seqs(&conn, "run"), [0]);
        let args = params!["run", "ExternalSignalRequested", "a"];
        assert!(seeks_the_outcome_index(&plan(&conn, OUTCOME_LOOKUP, args)));
        let outcome = r#"{"type":"ExternalSignalDelivered","data":{"signal_id":"a"}}"#;
        append_text(&conn, "run", 1, outcome);
        assert_eq!(pending_seqs(&conn, "run"), [0_i64; 0]);

        let version = |conn: &Connection| -> i64 {
            conn.query_row("PRAGMA schema_version", [], |row| row.get(0))
                .unwrap()
        };
        let before = version(&conn);
        install(&conn).unwrap();
        assert_eq!(version(&conn), before, "a current file stays as it is");
    }

    /// The applied set of a file, as the schema has it.
    fn applied_file() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_inbox_applied (delivery_id TEXT PRIMARY KEY, \
             outcome TEXT NOT NULL, applied_at INTEGER NOT NULL, target TEXT);",
        )
        .unwrap();
        conn
    }

    /// A front update answer keeps the output of the update. An erasure of
    /// the run that the record names tombstones that output, and keeps the
    /// rest of the answer. An answer of another run stays.
    #[test]
    fn an_erasure_tombstones_the_update_output_of_an_applied_front_answer() {
        let conn = applied_file();
        let (erased, kept) = (ExecutionId::new(), ExecutionId::new());
        let answer = |exec: ExecutionId| {
            InboxOutcome::Front(serde_json::json!({
                "answer": "update",
                "exec": exec,
                "update": { "update_id": "u-1", "result": { "Ok": { "secret": "update" } } },
            }))
        };
        record_applied(
            &conn,
            &PayloadCodecs::default(),
            "front:a",
            &answer(erased),
            Some(erased),
            1,
        )
        .unwrap();
        record_applied(
            &conn,
            &PayloadCodecs::default(),
            "front:b",
            &answer(kept),
            Some(kept),
            1,
        )
        .unwrap();

        assert_eq!(erase_applied(&conn, erased).unwrap(), 1);
        assert_eq!(erase_applied(&conn, erased).unwrap(), 0, "a second pass");
        let (outcome, target) = applied_row(&conn, &PayloadCodecs::default(), "front:a")
            .unwrap()
            .unwrap();
        assert_eq!(target, Some(erased));
        let InboxOutcome::Front(value) = outcome else {
            panic!("not a front answer: {outcome:?}");
        };
        assert_eq!(
            value["update"]["result"]["Ok"],
            serde_json::json!({ "_harvest_erased": true })
        );
        assert_eq!(value["update"]["update_id"], "u-1");
        let (outcome, _) = applied_row(&conn, &PayloadCodecs::default(), "front:b")
            .unwrap()
            .unwrap();
        assert!(serde_json::to_string(&outcome).unwrap().contains("secret"));
    }

    /// A relay signal holds its payload in the op. The erasure form keeps
    /// the rest of the op, so the op still parses.
    #[test]
    fn the_erasure_form_of_a_signal_op_keeps_the_op_readable() {
        let op = InboxOp::Signal {
            target: ExecutionId::new(),
            by_id: true,
            signal_name: "go".to_owned(),
            payload: serde_json::json!({ "secret": "signal" }),
            key: "relay:k".to_owned(),
        };
        let mut json = serde_json::to_value(&op).unwrap();
        assert_eq!(InboxOp::erase_json(&mut json), 1);
        assert_eq!(InboxOp::erase_json(&mut json), 0, "a second pass");
        let InboxOp::Signal { payload, key, .. } = serde_json::from_value(json).unwrap() else {
            panic!("not a signal");
        };
        assert_eq!(payload, serde_json::json!({ "_harvest_erased": true }));
        assert_eq!(key, "relay:k");
        let mut cancel = serde_json::to_value(InboxOp::Cancel {
            target: op.target(),
        })
        .unwrap();
        assert_eq!(InboxOp::erase_json(&mut cancel), 0);
    }

    #[test]
    fn the_grace_window_holds_until_the_age_passes_it() {
        let grace = Duration::from_secs(5);
        assert!(!grace_expired(0, 5_000_000, grace));
        assert!(grace_expired(0, 5_000_001, grace));
        assert!(!grace_expired(10, 0, grace));
    }
}
