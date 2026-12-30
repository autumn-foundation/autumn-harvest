//! Event store -- append-only persistence for workflow event histories.
//!
//! All writes go through [`append_events()`] which inserts atomically.
//! The `UNIQUE(workflow_exec_id, event_id)` constraint guarantees
//! that two workers cannot append conflicting events to the same workflow.

use crate::cached_stmt::CachePreparedDsl as _;
use crate::schema::harvest_workflow_executions_ext;
use crate::table_split::SetExt;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;

use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::models::{EventInsertRow, EventJson, NewHarvestEvent};
use crate::schema::{harvest_events, harvest_execution_summaries, harvest_workflow_executions};
use crate::types::ExecutionId;

/// Loaded event history for a single workflow execution.
///
/// Contains the deserialized events and the next `event_id` to use when
/// appending new events (i.e. one past the last existing event).
#[derive(Debug)]
pub struct EventHistory {
    pub exec_id: ExecutionId,
    pub events: Vec<WorkflowEvent>,
    pub next_event_id: i32,
}

/// Filters for loading child workflow execution rows under one parent.
#[derive(Debug, Clone, Default)]
pub struct WorkflowChildFilters {
    pub statuses: Vec<String>,
    pub workflow_name: Option<String>,
    pub cursor: Option<WorkflowChildCursor>,
    pub limit: Option<i64>,
}

/// Cursor anchor for paged child workflow queries.
#[derive(Debug, Clone)]
pub struct WorkflowChildCursor {
    pub started_at: jiff::Timestamp,
    pub exec_id: uuid::Uuid,
}

/// Whether a child workflow was spawned in await or detached mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AwaitMode {
    /// Parent suspended until the child's terminal result (classic spawn).
    Awaited,
    /// Parent did not suspend; child runs independently under a parent-close
    /// policy.
    Detached,
}

/// Operator-facing child workflow row used by management API read models.
#[derive(Debug, Clone)]
pub struct WorkflowChildRow {
    pub exec_id: ExecutionId,
    pub workflow_name: String,
    pub status: String,
    pub started_at: jiff::Timestamp,
    pub completed_at: Option<jiff::Timestamp>,
    pub error_summary: Option<String>,
    pub shard_id: i32,
    pub depth: u8,
    /// How this child was spawned (awaited or detached).
    pub await_mode: AwaitMode,
    /// For detached children, the policy applied when the parent closes. `None`
    /// for awaited children.
    pub parent_close_policy: Option<crate::types::ParentClosePolicy>,
}

type WorkflowChildProjection = (
    uuid::Uuid,
    String,
    String,
    crate::time::sql::SqlTimestamp,
    Option<crate::time::sql::SqlTimestamp>,
    Option<String>,
    i32,
    Option<String>,
);

/// The columns of a [`WorkflowChildRow`], in the order of
/// [`WorkflowChildProjection`]. Each child read selects them.
const WORKFLOW_CHILD_COLUMNS: (
    harvest_workflow_executions::id,
    harvest_workflow_executions::workflow_name,
    harvest_workflow_executions::state,
    harvest_workflow_executions::started_at,
    harvest_workflow_executions::completed_at,
    harvest_workflow_executions::error,
    harvest_workflow_executions::shard_id,
    harvest_workflow_executions::parent_close_policy,
) = (
    harvest_workflow_executions::id,
    harvest_workflow_executions::workflow_name,
    harvest_workflow_executions::state,
    harvest_workflow_executions::started_at,
    harvest_workflow_executions::completed_at,
    harvest_workflow_executions::error,
    harvest_workflow_executions::shard_id,
    harvest_workflow_executions::parent_close_policy,
);

/// The child rows of `rows`, each at `depth`.
fn workflow_child_rows(rows: Vec<WorkflowChildProjection>, depth: u8) -> Vec<WorkflowChildRow> {
    rows.into_iter()
        .map(
            |(
                id,
                workflow_name,
                state,
                started_at,
                completed_at,
                error,
                shard_id,
                parent_close_policy,
            )| {
                workflow_child_row_from_parts(
                    id,
                    workflow_name,
                    state,
                    started_at.to_jiff(),
                    completed_at.map(crate::time::sql::SqlTimestamp::to_jiff),
                    error,
                    shard_id,
                    depth,
                    parent_close_policy.as_deref(),
                )
            },
        )
        .collect()
}

/// The identity codec registry used by every non-codec-aware call site.
///
/// A `PayloadCodecs::default()` allocates an `Arc<RwLock<_>>` and a `String`
/// for its rotation state (issue #948). `append_events` and
/// `events_to_insert_rows*` are on the worker's hot write path with 20+ call
/// sites. A throwaway registry per append would be a real, if small,
/// regression for every deployment. One shared instance costs nothing and
/// behaves identically. It registers no keyed codec, so its rotation state is
/// inert.
pub(crate) static DEFAULT_PAYLOAD_CODECS: std::sync::LazyLock<crate::payload_codec::PayloadCodecs> =
    std::sync::LazyLock::new(crate::payload_codec::PayloadCodecs::default);

/// Convert in-memory events to insertable rows with sequential event IDs
/// starting from 0.
///
/// This is a convenience wrapper around [`events_to_insert_rows_from`] for
/// fresh workflow executions where the history starts empty.
pub fn events_to_insert_rows(
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
) -> Result<Vec<NewHarvestEvent<'_>>, crate::error::HarvestError> {
    events_to_insert_rows_from_with_codecs(exec_id, events, 0, &DEFAULT_PAYLOAD_CODECS)
}

/// Convert in-memory events to insertable rows with sequential event IDs
/// starting from `start_id`.
///
/// Use `start_id = 0` for new workflows. For appending to in-progress workflows,
/// pass the current event count so IDs continue sequentially.
///
/// # Panics
///
/// Panics if a `WorkflowEvent` variant fails to serialize to JSON. This should
/// never happen in practice since all variants derive `Serialize`.
pub fn events_to_insert_rows_from(
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    start_id: i32,
) -> Result<Vec<NewHarvestEvent<'_>>, crate::error::HarvestError> {
    events_to_insert_rows_from_with_codecs(exec_id, events, start_id, &DEFAULT_PAYLOAD_CODECS)
}

pub fn events_to_insert_rows_from_with_codecs<'a>(
    exec_id: ExecutionId,
    events: &'a [WorkflowEvent],
    start_id: i32,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> Result<Vec<NewHarvestEvent<'a>>, crate::error::HarvestError> {
    events
        .iter()
        .enumerate()
        .map(|(i, event)| {
            Ok(NewHarvestEvent {
                workflow_exec_id: exec_id.as_uuid(),
                event_id: event_id_at(start_id, i)?,
                event_type: event.type_name(),
                event_data: codecs.encode_event(event)?,
            })
        })
        .collect()
}

/// [`events_to_insert_rows_from_with_codecs`] for the append path, with each
/// `event_data` as JSON text (issue #2804).
///
/// [`crate::payload_codec::PayloadCodecs::encode_event_json`] writes the
/// text. On the common path it copies no payload tree. A caller that must
/// edit `event_data` uses the `Value` rows instead.
fn event_rows_from<'a>(
    exec_id: ExecutionId,
    events: &'a [WorkflowEvent],
    start_id: i32,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Vec<EventInsertRow<'a>>> {
    events
        .iter()
        .enumerate()
        .map(|(i, event)| {
            Ok(EventInsertRow {
                workflow_exec_id: exec_id.as_uuid(),
                event_id: event_id_at(start_id, i)?,
                event_type: event.type_name(),
                event_data: EventJson::Text(codecs.encode_event_json(event)?),
            })
        })
        .collect()
}

/// The event id of the event at `offset` in an append that starts at
/// `start_id`.
fn event_id_at(start_id: i32, offset: usize) -> HarvestResult<i32> {
    i32::try_from(offset)
        .ok()
        .and_then(|offset| start_id.checked_add(offset))
        .ok_or_else(|| crate::error::HarvestError::Database("Event ID overflow".to_string()))
}

/// Append events to a workflow's history in a single INSERT.
///
/// Returns the number of events inserted. A conflicting `start_id` fails with
/// a unique constraint violation, wrapped as
/// [`crate::error::HarvestError::Database`]. That conflict means two workers
/// tried to advance the same workflow simultaneously.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the INSERT fails (e.g. unique
/// constraint violation on `(workflow_exec_id, event_id)` or connection error).
pub async fn append_events(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    start_id: i32,
) -> HarvestResult<usize> {
    append_events_with_codecs(conn, exec_id, events, start_id, &DEFAULT_PAYLOAD_CODECS).await
}

/// Append events, encoding payload-bearing fields through `codecs` (issue #948).
///
/// The codec-aware sibling of [`append_events`], which delegates here with the
/// identity registry. Payloads are encoded under the **active** key of
/// `codecs`. So a write issued after a rotation lands under the new key, even
/// when the caller captured its registry clone before the flip. The rotation
/// state is shared across clones for exactly this reason.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the INSERT fails, or a
/// codec error if encoding a payload fails.
pub async fn append_events_with_codecs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    start_id: i32,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<usize> {
    if events.is_empty() {
        return Ok(0);
    }

    let rows = event_rows_from(exec_id, events, start_id, codecs)?;
    let (inserted, stamp) = insert_event_rows(conn, exec_id, &rows).await?;

    if let Some(last_event) = events.last() {
        // Issue #2253: a state change also evicts the owner's cache entry.
        crate::notify::notify_history_appended(
            conn,
            stamp,
            exec_id.as_uuid(),
            inserted,
            last_event.type_name(),
            crate::decision_owner::owner_wakes_enabled()
                && events.iter().any(WorkflowEvent::evicts_owner_cache),
        )
        .await?;
    }

    Ok(inserted)
}

/// Insert prepared event rows behind the DR write fence. Stages no NOTIFY.
///
/// Returns the row count, and the stamp of the insert when
/// [`crate::notify::stamp_wanted`] holds.
async fn insert_event_rows(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    rows: &[EventInsertRow<'_>],
) -> HarvestResult<(usize, Option<crate::notify::Stamp>)> {
    // Decide before the fence opens a transaction (issue #2125). Inside it, an
    // autocommit write would ask for a stamp. A failed stamp would then fail a
    // write that the probe path lets commit.
    let stamped = crate::notify::stamp_wanted(conn);
    // Cross-region DR write-authority fence (issue #954).
    //
    // Callers skip an empty append — it writes nothing, so there is nothing to
    // fence. When fencing is on, the fence runs in the **same
    // transaction** as the INSERT. That pairing is the whole guarantee. The
    // `ACCESS SHARE` of the fence read is what blocks the `ACCESS EXCLUSIVE`
    // of `bump_generation`. A lock taken by an autocommit statement is
    // released at statement end. Suppose the check and the insert ran as two
    // autocommit statements. A concurrent `harvest dr fence` could commit in
    // between. The stale worker would then still append history that the
    // operator had been told was fenced off.
    //
    // Most callers already hold a transaction, in which case `transaction()`
    // opens a savepoint and the outer lock already covers this. The wrapper is
    // skipped entirely when fencing is off, so the pre-#954 path is unchanged:
    // no fence read, no savepoint, one INSERT.
    //
    // A decision that pinned an owner tenure takes the same path (issue
    // #2251). `assert_fence` then also fences the owner row, so a stale owner
    // inserts nothing, also with the DR fence off.
    //
    // Inside a fenced scope of this connection, the start fence of the
    // transaction already holds the owner row (issue #2252). It also holds
    // the generation row of the pinned shard (issue #2255). When that row
    // covers this shard, the insert needs no savepoint and no second fence.
    if append_needs_fence(conn, exec_id) {
        Box::pin(
            conn.transaction::<_, crate::error::HarvestError, _>(async |conn| {
                crate::replication::assert_fence(conn, exec_id.shard()).await?;
                insert_events(conn, rows, stamped).await
            }),
        )
        .await
    } else {
        insert_events(conn, rows, stamped).await
    }
}

/// Whether an append for `exec_id` must fence before its insert.
///
/// See the comments in [`insert_event_rows`] for each case.
fn append_needs_fence(conn: &AsyncPgConnection, exec_id: ExecutionId) -> bool {
    !crate::replication::start_fence_covers(conn, exec_id.shard())
        && (crate::replication::FenceRegistry::is_enabled()
            || crate::decision_owner::pinned_decision().is_some())
}

/// Insert `rows` into `harvest_events`. Fences nothing and stages no NOTIFY.
///
/// With `stamped`, the insert also returns the stamp of its transaction. The
/// stage of its note then sends no probe (issue #2125).
///
/// A shared reference lets a caller send it in a pipeline.
async fn insert_events(
    conn: &AsyncPgConnection,
    rows: &[EventInsertRow<'_>],
    stamped: bool,
) -> HarvestResult<(usize, Option<crate::notify::Stamp>)> {
    let mut shared = conn;
    let _phase = crate::worker::PersistPhaseTimer::start(crate::telemetry::PersistPhase::Events);
    // A batch insert is unsafe to cache for diesel, because its text holds
    // the row count. A small batch has a bounded set of texts (issue #2651).
    let insert = diesel::insert_into(harvest_events::table).values(rows);
    if !stamped {
        let inserted = insert
            .cache_small_batch(rows.len())
            .execute(&mut shared)
            .await
            .map_err(crate::error::database_error)?;
        return Ok((inserted, None));
    }
    let stamps = insert
        .returning(crate::notify::stamp_returning())
        .cache_small_batch(rows.len())
        .get_results::<crate::notify::Stamp>(&mut shared)
        .await
        .map_err(crate::error::database_error)?;
    Ok((stamps.len(), stamps.into_iter().next()))
}

/// An append that is encoded and fenced, and that is ready for a pipeline.
///
/// [`append_events_with_codecs`] is the same append in one call. This type
/// splits it: [`send`](Self::send) goes in a pipeline, and
/// [`notify`](Self::notify) follows once every reply of the pipeline is good.
pub(crate) struct PreparedAppend<'a> {
    exec_id: ExecutionId,
    rows: Vec<EventInsertRow<'a>>,
    /// The insert returns the stamp of its transaction.
    stamped: bool,
    last_type: &'static str,
    evict: bool,
}

impl<'a> PreparedAppend<'a> {
    /// Encode `events` for one insert at `start_id`.
    ///
    /// Returns `None` when the append does not fit in a pipeline:
    ///
    /// - It is empty.
    /// - It needs a fence of its own. The fence reply must come before the
    ///   insert. See [`insert_event_rows`].
    ///
    /// Call it inside the transaction that the append belongs to.
    ///
    /// # Errors
    ///
    /// Returns a codec error when a payload does not encode.
    pub(crate) fn new(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        events: &'a [WorkflowEvent],
        start_id: i32,
        codecs: &crate::payload_codec::PayloadCodecs,
    ) -> HarvestResult<Option<Self>> {
        let Some(last_event) = events.last() else {
            return Ok(None);
        };
        if append_needs_fence(conn, exec_id) {
            return Ok(None);
        }
        Ok(Some(Self {
            exec_id,
            rows: event_rows_from(exec_id, events, start_id, codecs)?,
            stamped: crate::notify::stamp_wanted(conn),
            last_type: last_event.type_name(),
            evict: crate::decision_owner::owner_wakes_enabled()
                && events.iter().any(WorkflowEvent::evicts_owner_cache),
        }))
    }

    /// Insert the rows. It stages no wake.
    ///
    /// # Errors
    ///
    /// Same as [`append_events_with_codecs`].
    pub(crate) async fn send(
        &self,
        shared: &AsyncPgConnection,
    ) -> HarvestResult<(usize, Option<crate::notify::Stamp>)> {
        insert_events(shared, &self.rows, self.stamped).await
    }

    /// Stage the wake of the append, from the reply of [`send`](Self::send).
    ///
    /// # Errors
    ///
    /// Returns a database error when the stage call fails.
    pub(crate) async fn notify(
        self,
        conn: &mut AsyncPgConnection,
        (inserted, stamp): (usize, Option<crate::notify::Stamp>),
    ) -> HarvestResult<()> {
        crate::notify::notify_history_appended(
            conn,
            stamp,
            self.exec_id.as_uuid(),
            inserted,
            self.last_type,
            self.evict,
        )
        .await
    }
}

/// Append a decision boundary when the decision grew the history (issue #1833).
///
/// Call it only for a decision that writes events of its own. As a second
/// guard, the boundary goes in only when the history grew since
/// `decision_start`, the next event id when the decision loaded its history.
///
/// Call it inside the transaction that persists the decision outcome. The
/// `FOR UPDATE` lock in [`next_event_id_for`] keeps the id valid.
///
/// The insert adds a trailing note to the staged NOTIFY. The `event_count`
/// of the wake counts the boundary. Its `last_event_type` stays the
/// decision's outcome, so a listener still sees, say, `WorkflowCompleted`.
///
/// `running_cap` is the event hard cap when the run stays running. The
/// boundary is skipped when it would bring the history to that cap.
///
/// Returns `true` when it appended the boundary.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if a query fails, or a
/// codec error if encoding fails.
pub(crate) async fn append_decision_boundary(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    decision_start: i32,
    running_cap: Option<u64>,
    boundary: &WorkflowEvent,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<bool> {
    let next_id = next_event_id_for(conn, exec_id).await?;
    if next_id <= decision_start {
        return Ok(false);
    }
    // A boundary never brings a running history to its hard cap. The cap
    // check counts rows before persistence, so it cannot foresee every row.
    // A grant after a busy mutex frees is one example. Such a row can leave
    // room for the decision but not for its boundary. That decision then
    // has no boundary.
    let after = u64::try_from(next_id).unwrap_or(0).saturating_add(1);
    if running_cap.is_some_and(|cap| after >= cap) {
        return Ok(false);
    }
    let rows = event_rows_from(exec_id, std::slice::from_ref(boundary), next_id, codecs)?;
    let (_, stamp) = insert_event_rows(conn, exec_id, &rows).await?;
    crate::notify::notify_trailing_events_appended(
        conn,
        stamp,
        exec_id.as_uuid(),
        rows.len(),
        boundary.type_name(),
    )
    .await?;
    Ok(true)
}

/// Append events, offloading any over-threshold payload fields (issue #524).
///
/// Offloads to the configured
/// [`PayloadOffloader`](crate::payload_store::PayloadOffloader).
/// When `offloader` is `None` this delegates verbatim to [`append_events`], so a
/// deployment with no `PayloadStore` registered sees byte-for-byte identical
/// behaviour. Otherwise the payload-bearing fields of each event are offloaded
/// after codec encode. Each blob created gets a per-execution reference row in
/// `harvest_payload_refs`. The retention sweep then can GC it when the
/// execution is collected.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError`] on a store `put` failure, serialization
/// error, or INSERT failure.
#[cfg(feature = "db")]
pub async fn append_events_offloaded(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    start_id: i32,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
) -> HarvestResult<usize> {
    append_events_offloaded_with_codecs(
        conn,
        exec_id,
        events,
        start_id,
        offloader,
        &DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// Append events through both the codec and the offloader (issues #948, #1243).
///
/// Composition order is the one ADR-0003 fixes and issue #524 assumes: **encode
/// first, then offload.** The codec turns a payload into ciphertext. The
/// offloader then decides whether that ciphertext is large enough to move out
/// of line, and leaves a reference envelope behind. The reverse order would
/// hand the codec a reference envelope to encrypt. That orphans the blob. It
/// leaves a row whose payload cannot be resolved without the key. For this
/// reason the rotation sweep skips offload envelopes and does not re-encode
/// them.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if either INSERT fails, a
/// codec error if encoding fails, or a payload-store error if offload fails.
pub async fn append_events_offloaded_with_codecs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    start_id: i32,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<usize> {
    let Some(offloader) = offloader else {
        return append_events_with_codecs(conn, exec_id, events, start_id, codecs).await;
    };
    if events.is_empty() {
        return Ok(0);
    }

    let mut rows = events_to_insert_rows_from_with_codecs(exec_id, events, start_id, codecs)?;
    let mut all_refs: Vec<crate::payload_store::OffloadedRef> = Vec::new();
    // Issue #2251: a pinned decision can upload inside its transaction. The
    // owner fence bounds idle time by the TTL, so widen it for the upload.
    crate::decision_owner::start_upload_allowance(conn).await?;
    for row in &mut rows {
        let refs = offloader.offload_event_value(&mut row.event_data).await?;
        all_refs.extend(refs);
    }
    crate::decision_owner::end_upload_allowance(conn).await?;
    let rows: Vec<EventInsertRow<'_>> = rows.into_iter().map(EventInsertRow::from).collect();

    // The event INSERT and the ref INSERT share one transaction. A failed ref
    // INSERT then cannot leave events with offload envelopes but no matching
    // harvest_payload_refs rows. Such blobs would be permanently invisible to
    // the GC sweep.
    // Decide before the transaction below opens (issue #2125). Inside it, an
    // autocommit write would ask for a stamp. A failed stamp would then fail a
    // write that the probe path lets commit.
    let stamped = crate::notify::stamp_wanted(conn);
    let (inserted, stamp) = Box::pin(conn.transaction::<_, crate::error::HarvestError, _>(
        async |conn| {
            // Cross-region DR write-authority fence (issue #954), inside the
            // transaction and *after* the offload upload above. A check before
            // the upload was doubly wrong. First, its `ACCESS SHARE` was
            // released before the INSERT began. So it was no barrier at all on
            // an autocommit caller. Second, on a transactional caller it held
            // the lock across an unbounded network upload. An operator fencing
            // during an incident then queued behind the slowest payload PUT.
            crate::replication::assert_fence(conn, exec_id.shard()).await?;

            let inserted = insert_events(conn, &rows, stamped).await?;
            if !all_refs.is_empty() {
                insert_payload_refs(conn, exec_id, &all_refs).await?;
            }
            Ok(inserted)
        },
    ))
    .await?;

    if let Some(last_event) = events.last() {
        // Issue #2253: a state change also evicts the owner's cache entry.
        crate::notify::notify_history_appended(
            conn,
            stamp,
            exec_id.as_uuid(),
            inserted,
            last_event.type_name(),
            crate::decision_owner::owner_wakes_enabled()
                && events.iter().any(WorkflowEvent::evicts_owner_cache),
        )
        .await?;
    }

    Ok(inserted)
}

/// Append events like [`append_events_offloaded_with_codecs`], but apply
/// `patch` to the encoded rows before the INSERT.
///
/// Continue-as-new must carry the predecessor's stored `last_completion_result`
/// into the successor's `WorkflowStarted` byte-identical. A second encode would
/// wrap ciphertext in ciphertext (issue #1243). The value used to be patched in
/// with an UPDATE after the INSERT. That was a third in-place writer of
/// `harvest_events.event_data`, which the append-only invariant forbids. The
/// patch now runs on the rows before they are written, so the row is inserted
/// once, complete.
///
/// The patch runs after offload, so an offload envelope in the patched value
/// is never offloaded again.
///
/// # Errors
///
/// Same as [`append_events_offloaded_with_codecs`].
#[cfg(feature = "db")]
pub(crate) async fn append_events_offloaded_with_codecs_and_patch(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    start_id: i32,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    codecs: &crate::payload_codec::PayloadCodecs,
    patch: impl FnOnce(&mut [NewHarvestEvent<'_>]),
) -> HarvestResult<usize> {
    if events.is_empty() {
        return Ok(0);
    }

    let mut rows = events_to_insert_rows_from_with_codecs(exec_id, events, start_id, codecs)?;
    let mut all_refs: Vec<crate::payload_store::OffloadedRef> = Vec::new();
    if let Some(offloader) = offloader {
        // Issue #2251: widen the idle bound for the upload, as above.
        crate::decision_owner::start_upload_allowance(conn).await?;
        for row in &mut rows {
            let refs = offloader.offload_event_value(&mut row.event_data).await?;
            all_refs.extend(refs);
        }
        crate::decision_owner::end_upload_allowance(conn).await?;
    }
    patch(&mut rows);
    let rows: Vec<EventInsertRow<'_>> = rows.into_iter().map(EventInsertRow::from).collect();

    // One transaction for the fence, the events and the refs, for the reasons
    // `append_events_offloaded_with_codecs` gives. Decide on the stamp before
    // that transaction opens, for the same reason (issue #2125).
    let stamped = crate::notify::stamp_wanted(conn);
    let (inserted, stamp) = Box::pin(conn.transaction::<_, crate::error::HarvestError, _>(
        async |conn| {
            crate::replication::assert_fence(conn, exec_id.shard()).await?;
            let inserted = insert_events(conn, &rows, stamped).await?;
            if !all_refs.is_empty() {
                insert_payload_refs(conn, exec_id, &all_refs).await?;
            }
            Ok(inserted)
        },
    ))
    .await?;

    if let Some(last_event) = events.last() {
        // Issue #2253: a state change also evicts the owner's cache entry.
        crate::notify::notify_history_appended(
            conn,
            stamp,
            exec_id.as_uuid(),
            inserted,
            last_event.type_name(),
            crate::decision_owner::owner_wakes_enabled()
                && events.iter().any(WorkflowEvent::evicts_owner_cache),
        )
        .await?;
    }

    Ok(inserted)
}

/// Postgres's per-statement bind-parameter ceiling (issue #1589). Mirrors
/// `queue::enqueue_batch`'s identical constant -- kept as a separate copy
/// here since the two chunkers bound different row shapes.
#[cfg(feature = "db")]
const POSTGRES_MAX_BIND_PARAMS: usize = 65_535;

/// [`NewHarvestEvent`]'s field count. Pinned by a regression test below so
/// an added column is caught, not silently under-counted.
#[cfg(feature = "db")]
const NEW_HARVEST_EVENT_COLUMNS: usize = 4;

/// Rows per chunk, floored so `ROWS_PER_EVENT_INSERT_CHUNK *
/// NEW_HARVEST_EVENT_COLUMNS` never reaches [`POSTGRES_MAX_BIND_PARAMS`].
#[cfg(feature = "db")]
const ROWS_PER_EVENT_INSERT_CHUNK: usize = POSTGRES_MAX_BIND_PARAMS / NEW_HARVEST_EVENT_COLUMNS;

/// [`crate::models::NewHarvestPayloadRef`]'s field count (issue #1589: a
/// batch's offloaded refs need their own chunk bound, not just the event
/// rows). Pinned by a regression test below.
#[cfg(feature = "db")]
const NEW_HARVEST_PAYLOAD_REF_COLUMNS: usize = 4;

/// Rows per chunk, floored so `ROWS_PER_PAYLOAD_REF_INSERT_CHUNK *
/// NEW_HARVEST_PAYLOAD_REF_COLUMNS` never reaches [`POSTGRES_MAX_BIND_PARAMS`].
#[cfg(feature = "db")]
const ROWS_PER_PAYLOAD_REF_INSERT_CHUNK: usize =
    POSTGRES_MAX_BIND_PARAMS / NEW_HARVEST_PAYLOAD_REF_COLUMNS;

/// Byte budget on one chunk's summed `event_data` size. Mirrors
/// `queue::enqueue_batch`'s identical-purpose `MAX_CHUNK_PAYLOAD_BYTES`.
///
/// [`ROWS_PER_EVENT_INSERT_CHUNK`] alone bounds parameter count, not
/// memory. A `WorkflowStarted` input may validly reach
/// [`crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES`] (2 MiB). Offload
/// (issue #524) only shrinks it when a `PayloadOffloader` is configured,
/// and only once the threshold is crossed. Without this bound, a fan-out
/// of thousands of near-max-size children could still build one
/// multi-gigabyte `INSERT`.
#[cfg(feature = "db")]
const MAX_EVENT_CHUNK_PAYLOAD_BYTES: usize = 8 * 1024 * 1024; // 4x DEFAULT_MAX_WORKFLOW_INPUT_BYTES

#[cfg(feature = "db")]
const _: () = assert!(
    MAX_EVENT_CHUNK_PAYLOAD_BYTES as u64 == 4 * crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES
);

/// Exact byte length `serde_json::to_vec(value)` would produce, without
/// allocating that `Vec`. Mirrors `queue.rs`'s identical helper, generic
/// over anything `Serialize` (issue #1589) so it can measure a
/// `WorkflowEvent` directly, before that event is ever encoded.
#[cfg(feature = "db")]
fn json_byte_len<T: serde::Serialize>(value: &T) -> usize {
    struct CountingWriter(usize);
    impl std::io::Write for CountingWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = CountingWriter(0);
    let _ = serde_json::to_writer(&mut counter, value);
    counter.0
}

/// Splits `events` into `[start, end)` index ranges, each within both
/// [`ROWS_PER_EVENT_INSERT_CHUNK`] rows and
/// [`MAX_EVENT_CHUNK_PAYLOAD_BYTES`] of summed event size.
///
/// Measured directly from each `WorkflowEvent` (issue #1589), before
/// any [`NewHarvestEvent`] row is built, encoded, or
/// offloaded. Peak memory during that build therefore stays bounded by
/// one chunk, not the whole `events` slice. This is a size ESTIMATE, not
/// the exact post-encode/post-offload byte count -- a codec or an offload
/// can shrink or grow a payload. The budget is wide enough to absorb that
/// slack, the same way `queue.rs`'s own pre-transformation measurement
/// does for `enqueue_batch`.
///
/// Mirrors `queue.rs`'s `compute_chunk_bounds` shape. A non-empty `events`
/// always returns at least one range, and every event falls into exactly
/// one of them, in order.
#[cfg(feature = "db")]
fn compute_event_chunk_bounds(events: &[(ExecutionId, WorkflowEvent)]) -> Vec<(usize, usize)> {
    let mut chunk_bounds = Vec::new();
    let mut chunk_start = 0_usize;
    while chunk_start < events.len() {
        let mut chunk_end = chunk_start + 1;
        let mut payload_bytes = json_byte_len(&events[chunk_start].1);
        while chunk_end < events.len() && chunk_end - chunk_start < ROWS_PER_EVENT_INSERT_CHUNK {
            let next_bytes = json_byte_len(&events[chunk_end].1);
            if payload_bytes + next_bytes > MAX_EVENT_CHUNK_PAYLOAD_BYTES {
                break;
            }
            payload_bytes += next_bytes;
            chunk_end += 1;
        }
        chunk_bounds.push((chunk_start, chunk_end));
        chunk_start = chunk_end;
    }
    chunk_bounds
}

/// The distinct shards `events` represents, sorted and deduplicated.
///
/// Issue #1589: [`append_new_execution_started_events_batch`] is a `pub`
/// helper. It must not assume every event shares one shard just because
/// its only current caller happens to guarantee that. Every distinct
/// shard here gets its own DR fence check.
#[cfg(feature = "db")]
fn distinct_shards(events: &[(ExecutionId, WorkflowEvent)]) -> Vec<crate::types::ShardId> {
    let mut shards: Vec<crate::types::ShardId> =
        events.iter().map(|(exec_id, _)| exec_id.shard()).collect();
    shards.sort_unstable();
    shards.dedup();
    shards
}

/// Append one `WorkflowStarted` event per execution, batched.
///
/// One multi-row `INSERT` per chunk, instead of one `INSERT` per execution
/// (issue #1589 -- the local awaited-child fan-out loop in `worker.rs`'s
/// `persist_all_started_child_workflows`).
///
/// Every execution here is brand new, so its history is empty and every row
/// uses `event_id = 0`. Unlike a single execution's own event append, no row
/// here re-reads `MAX(event_id) FOR UPDATE` to serialize against a sibling.
/// There is no sibling sharing an execution id to serialize against.
///
/// `events` is not required to share one shard. The only current
/// caller's local children always land on the parent's shard (issue
/// #956), and so happen to. This is a `pub` helper another caller could
/// reach with mixed shards. So the DR write-authority fence (issue
/// #954) is asserted for every DISTINCT shard a chunk represents, not
/// just its first event's. Each check runs inside that chunk's own
/// transaction, paired with its `INSERT`s. A single-shard chunk pays
/// for exactly one fence check, same as before.
///
/// **Atomicity is per chunk, not across the whole call** (issue #1589).
/// Each chunk commits in its own transaction, opened after that chunk's
/// offload upload. It is never one transaction wrapping every chunk,
/// which would hold the DR fence lock across every chunk's upload. A
/// caller that needs the whole batch to succeed or fail together, across
/// chunk boundaries, must wrap this call in its own enclosing
/// transaction. A failure then rolls back every chunk's savepoint too,
/// not just the one that failed. The only current caller already does
/// this. `events` here is always well under one chunk in practice.
/// Even when it is not, `persist_all_started_child_workflows` calls this
/// from inside its own outer transaction.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on `INSERT` failure, a
/// codec error on encode failure, or a payload-store error on offload
/// failure.
#[cfg(feature = "db")]
pub async fn append_new_execution_started_events_batch(
    conn: &mut AsyncPgConnection,
    events: &[(ExecutionId, WorkflowEvent)],
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    use crate::models::NewHarvestPayloadRef;
    use crate::schema::harvest_payload_refs;

    if events.is_empty() {
        return Ok(());
    }

    // Chunk boundaries are decided up front from `events` itself (issue
    // #1589), before any row is encoded or offloaded. Each
    // chunk then builds, encodes, offloads, and inserts its own small row
    // `Vec`s in turn. Peak memory therefore stays bounded by one chunk's
    // payload, not the whole `events` slice.
    //
    // The DR write-authority fence (issue #954) is asserted separately,
    // per chunk, in its OWN transaction. That transaction opens AFTER
    // that chunk's offload upload -- never one transaction wrapping
    // every chunk (issue #1589). `assert_fence`'s `FOR SHARE` row lock
    // is held until its transaction commits, not released between
    // statements. One transaction around the whole loop would hold that
    // lock across every chunk's network upload. That would block a
    // concurrent DR fencing operation for the whole batch.
    // `append_events_offloaded_with_codecs` fixed this identical hazard
    // for the single-execution append path by uploading before the
    // fenced transaction opens. This mirrors it once per chunk.
    for (start, end) in compute_event_chunk_bounds(events) {
        let chunk_shards = distinct_shards(&events[start..end]);

        // Offload runs before the fenced transaction below, exactly like
        // `append_events_offloaded_with_codecs` (encode-then-offload,
        // ADR-0003). The offloader edits a `Value`. Without it, each row
        // takes the JSON text form (issue #2804).
        let mut ref_rows: Vec<NewHarvestPayloadRef> = Vec::new();
        let rows: Vec<EventInsertRow<'_>> = if let Some(offloader) = offloader {
            let mut rows: Vec<NewHarvestEvent<'_>> = events[start..end]
                .iter()
                .map(|(exec_id, event)| {
                    Ok(NewHarvestEvent {
                        workflow_exec_id: exec_id.as_uuid(),
                        event_id: 0,
                        event_type: event.type_name(),
                        event_data: codecs.encode_event(event)?,
                    })
                })
                .collect::<Result<_, crate::error::HarvestError>>()?;
            for row in &mut rows {
                let refs = offloader.offload_event_value(&mut row.event_data).await?;
                ref_rows.extend(refs.into_iter().map(|r| NewHarvestPayloadRef {
                    blob_key: r.blob_key,
                    workflow_exec_id: row.workflow_exec_id,
                    store_id: r.store_id,
                    byte_len: i64::try_from(r.byte_len).unwrap_or(i64::MAX),
                }));
            }
            rows.into_iter().map(EventInsertRow::from).collect()
        } else {
            events[start..end]
                .iter()
                .map(|(exec_id, event)| {
                    Ok(EventInsertRow {
                        workflow_exec_id: exec_id.as_uuid(),
                        event_id: 0,
                        event_type: event.type_name(),
                        event_data: EventJson::Text(codecs.encode_event_json(event)?),
                    })
                })
                .collect::<HarvestResult<_>>()?
        };

        Box::pin(
            conn.transaction::<(), crate::error::HarvestError, _>(async |conn| {
                for shard in &chunk_shards {
                    crate::replication::assert_fence(conn, *shard).await?;
                }
                let phase =
                    crate::worker::PersistPhaseTimer::start(crate::telemetry::PersistPhase::Events);
                diesel::insert_into(harvest_events::table)
                    .values(&rows)
                    .cache_small_batch(rows.len())
                    .execute(conn)
                    .await
                    .map_err(crate::error::database_error)?;
                drop(phase);

                for ref_chunk in ref_rows.chunks(ROWS_PER_PAYLOAD_REF_INSERT_CHUNK) {
                    diesel::insert_into(harvest_payload_refs::table)
                        .values(ref_chunk)
                        .on_conflict_do_nothing()
                        .execute(conn)
                        .await
                        .map_err(crate::error::database_error)?;
                }
                Ok(())
            }),
        )
        .await?;
        drop(rows);
        drop(ref_rows);
    }

    for (exec_id, event) in events {
        crate::notify::notify_workflow_events_appended(
            conn,
            exec_id.as_uuid(),
            1,
            event.type_name(),
        )
        .await?;
    }

    Ok(())
}

/// Record per-execution references to offloaded payload blobs (issue #524).
///
/// Idempotent: a duplicate `(blob_key, workflow_exec_id)` row is ignored, so a
/// retried append or a carry-forward of an already-referenced key is safe.
#[cfg(feature = "db")]
pub async fn insert_payload_refs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    refs: &[crate::payload_store::OffloadedRef],
) -> HarvestResult<()> {
    use crate::models::NewHarvestPayloadRef;
    use crate::schema::harvest_payload_refs;

    if refs.is_empty() {
        return Ok(());
    }
    let rows: Vec<NewHarvestPayloadRef> = refs
        .iter()
        .map(|r| NewHarvestPayloadRef {
            blob_key: r.blob_key.clone(),
            workflow_exec_id: exec_id.as_uuid(),
            store_id: r.store_id.clone(),
            byte_len: i64::try_from(r.byte_len).unwrap_or(i64::MAX),
        })
        .collect();
    // Each row binds four parameters. Chunks keep a statement far below the
    // Postgres limit of 65,535, so a long fork prefix still inserts.
    for chunk in rows.chunks(1_000) {
        diesel::insert_into(harvest_payload_refs::table)
            .values(chunk)
            .on_conflict_do_nothing()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }
    Ok(())
}

/// Load all blob references for an execution (issue #524). Used by the retention
/// sweep to discover an execution's blobs before deleting it.
#[cfg(feature = "db")]
pub async fn load_payload_refs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<crate::payload_store::OffloadedRef>> {
    use crate::schema::harvest_payload_refs::dsl;

    let rows: Vec<(String, String, i64)> = dsl::harvest_payload_refs
        .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
        .select((dsl::blob_key, dsl::store_id, dsl::byte_len))
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(rows
        .into_iter()
        .map(
            |(blob_key, store_id, byte_len)| crate::payload_store::OffloadedRef {
                blob_key,
                store_id,
                byte_len: byte_len.max(0).cast_unsigned(),
            },
        )
        .collect())
}

/// One reference to each of `keys` that any execution on this shard holds.
///
/// A copied history can name a blob that its direct source does not
/// reference. A reset from before issue #2000 copied envelopes without
/// references, for example. The rows are locked `FOR SHARE`. Retention then
/// cannot drop the last reference to a blob before the caller commits its own.
#[cfg(feature = "db")]
pub async fn load_payload_refs_for_keys(
    conn: &mut AsyncPgConnection,
    keys: &[String],
) -> HarvestResult<Vec<crate::payload_store::OffloadedRef>> {
    use crate::schema::harvest_payload_refs::dsl;

    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let wanted: Vec<&str> = keys.iter().map(String::as_str).collect();
    let rows: Vec<(String, String, i64)> = dsl::harvest_payload_refs
        .filter(dsl::blob_key.eq_any(wanted))
        .select((dsl::blob_key, dsl::store_id, dsl::byte_len))
        .for_share()
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;
    let mut seen = std::collections::HashSet::new();
    Ok(rows
        .into_iter()
        .filter(|(blob_key, _, _)| seen.insert(blob_key.clone()))
        .map(
            |(blob_key, store_id, byte_len)| crate::payload_store::OffloadedRef {
                blob_key,
                store_id,
                byte_len: byte_len.max(0).cast_unsigned(),
            },
        )
        .collect())
}

/// Whether any execution still references `blob_key` (issue #524).
///
/// The retention sweep calls this after an execution row (and its
/// cascade-deleted refs) is gone to decide whether the blob may be deleted.
#[cfg(feature = "db")]
pub async fn blob_key_still_referenced(
    conn: &mut AsyncPgConnection,
    blob_key: &str,
) -> HarvestResult<bool> {
    use crate::schema::harvest_payload_refs::dsl;

    let found: Option<String> = dsl::harvest_payload_refs
        .filter(dsl::blob_key.eq(blob_key))
        .select(dsl::blob_key)
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(found.is_some())
}

/// Return the subset of `blob_keys` that are still referenced by at least one
/// execution (issue #524).
///
/// The retention sweep uses it to check all of a candidate's blobs in one
/// query, not one query per blob. That avoids the N+1 pattern.
#[cfg(feature = "db")]
pub async fn batch_blob_keys_still_referenced(
    conn: &mut AsyncPgConnection,
    blob_keys: &[String],
) -> HarvestResult<std::collections::HashSet<String>> {
    use crate::schema::harvest_payload_refs::dsl;

    if blob_keys.is_empty() {
        return Ok(std::collections::HashSet::new());
    }

    let still_referenced: Vec<String> = dsl::harvest_payload_refs
        .filter(dsl::blob_key.eq_any(blob_keys))
        .select(dsl::blob_key)
        .distinct()
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(still_referenced.into_iter().collect())
}

/// Fetch the raw (un-inflated) `data.last_completion_result` of an execution's
/// first event (issue #524).
///
/// Used by continue-as-new carry-forward to copy an offloaded carryover
/// envelope into the successor WITHOUT re-uploading.
///
/// Returns `None` if the execution has no events or the field is absent.
#[cfg(feature = "db")]
pub async fn load_raw_started_carryover(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<serde_json::Value>> {
    use crate::models::HarvestEvent;

    let row: Option<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(row.and_then(|r| {
        r.event_data
            .get("data")
            .and_then(|d| d.get("last_completion_result"))
            .cloned()
    }))
}

/// Append a single event to a workflow's history without loading the full log.
///
/// Delegates to [`append_single_event_with_codecs`] under the identity
/// registry (issue #1243). A payload-bearing call site should use the
/// `_with_codecs` sibling instead. This wrapper exists for tests that do not
/// exercise a configured codec.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query or insert fails,
/// or [`crate::error::HarvestError::NotFound`] if the execution does not exist.
pub async fn append_single_event(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    event: WorkflowEvent,
) -> HarvestResult<()> {
    append_single_event_with_codecs(conn, exec_id, event, &DEFAULT_PAYLOAD_CODECS).await
}

/// [`append_single_event`], encoding payload-bearing fields through `codecs`
/// (issue #1243).
///
/// Acquires a row-level lock on the workflow execution before reading
/// `MAX(event_id)`. That serializes concurrent appenders (management API
/// paths, timeout enforcement), so they never race to allocate the same event
/// ID. Must be called inside a transaction. The lock is held until the
/// transaction commits or rolls back.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query or insert fails,
/// or [`crate::error::HarvestError::NotFound`] if the execution does not exist.
pub async fn append_single_event_with_codecs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    event: WorkflowEvent,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    use crate::models::WorkflowExecution;
    use crate::schema::harvest_workflow_executions;
    use diesel::dsl::max;

    // Cross-region DR fence (see `replication::assert_fence`), before the
    // execution row lock. A fenced worker then releases immediately. It does
    // not hold a lock that the region that now owns this data needs.
    crate::replication::assert_fence(conn, exec_id.shard()).await?;

    // Lock the parent execution row so that concurrent callers serialise their
    // MAX(event_id) + INSERT pairs — preventing a duplicate-event-id collision
    // on the UNIQUE(workflow_exec_id, event_id) constraint.
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .for_update()
        .select(WorkflowExecution::as_select())
        // A load by primary key has one plan. `first` adds this limit.
        .limit(1)
        .cache_prepared()
        .get_result(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .ok_or_else(|| {
            crate::error::HarvestError::NotFound(format!("workflow execution {exec_id}"))
        })?;

    let max_id: Option<i32> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(max(harvest_events::event_id))
        .first(conn)
        .await
        .map_err(crate::error::database_error)?;

    let next_id = max_id.map_or(0, |id| id.saturating_add(1));
    append_events_with_codecs(conn, exec_id, &[event], next_id, codecs).await?;
    Ok(())
}

/// Read the next event id (`MAX(event_id) + 1`) for an execution's history.
///
/// It takes the same `FOR UPDATE` row lock as [`append_single_event`]. So the
/// returned value stays valid for a later append inside the same transaction.
/// Returns `0` when the execution has no events yet.
///
/// A caller with an in-memory event-id cursor must use this, not a fixed
/// increment. It re-synchronises after another code path appended a
/// **variable** number of events onto the same history within the
/// transaction. An example is `notify_awaited_parent_of_child_terminal`. It
/// appends the child terminal plus zero or more preceding materialized
/// `__child_timeout` `TimerFired` deadlines (issue #779). Re-reading the true
/// next id prevents a later append from reusing a consumed id and colliding on
/// the `UNIQUE(workflow_exec_id, event_id)` constraint.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query fails, or
/// [`crate::error::HarvestError::NotFound`] if the execution does not exist.
#[doc(hidden)]
pub async fn next_event_id_for(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<i32> {
    use crate::schema::harvest_workflow_executions;
    use diesel::dsl::max;

    // The row is read only to lock it and to prove it exists. Selecting the
    // id alone skips the JSONB columns. Each decision runs this for its
    // boundary (issue #1833).
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .for_update()
        .select(harvest_workflow_executions::id)
        .first::<uuid::Uuid>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .ok_or_else(|| {
            crate::error::HarvestError::NotFound(format!("workflow execution {exec_id}"))
        })?;

    let max_id: Option<i32> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(max(harvest_events::event_id))
        .first(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(max_id.map_or(0, |id| id.saturating_add(1)))
}

/// Count an execution's durably-persisted `harvest_events` rows.
///
/// Lock-free (no `FOR UPDATE`, no execution-row existence check) and
/// autocommit-safe -- unlike [`next_event_id_for`], which is meant for
/// in-transaction use and raises [`crate::error::HarvestError::NotFound`] on
/// a missing execution. This is a best-effort read for post-commit telemetry
/// decisions (issue #704's history-bloat soft-threshold warning). The caller
/// already knows the execution exists, because it just persisted a decision
/// cycle for it. So a `NotFound` distinction is unnecessary here. An
/// execution with zero rows (impossible in practice) simply counts 0.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query fails.
pub(crate) async fn count_history_events(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<u64> {
    use diesel::dsl::count_star;

    let count: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(count_star())
        .first(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(u64::try_from(count).unwrap_or(0))
}

/// Stored bytes of the events with `from <= event_id < to` (issue #1804).
///
/// The measure is `pg_column_size(event_data)`, the same as the tenant
/// `max_history_bytes` quota. The upper bound keeps a concurrent append out of
/// the sum, so an incremental caller never counts one event twice.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query fails.
pub(crate) async fn sum_history_bytes_between(
    conn: &AsyncPgConnection,
    exec_id: ExecutionId,
    from_event_id: i32,
    to_event_id: i32,
) -> HarvestResult<u64> {
    let mut shared = conn;
    crate::const_sql! {
        /// The stored bytes of the selected events. A constant fragment
        /// keeps the statement cached (issue #2651).
        StoredBytesSum: diesel::sql_types::BigInt =
            "COALESCE(SUM(pg_column_size(event_data)), 0)::bigint"
    }

    if from_event_id >= to_event_id {
        return Ok(0);
    }
    let bytes: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(harvest_events::event_id.ge(from_event_id))
        .filter(harvest_events::event_id.lt(to_event_id))
        .select(crate::cached_stmt::ConstSql::<StoredBytesSum>::new())
        .first(&mut shared)
        .await
        .map_err(crate::error::database_error)?;

    Ok(u64::try_from(bytes).unwrap_or(0))
}

/// Durably admit an update into a workflow's event history.
///
/// Opens a transaction and takes a row-level `FOR UPDATE` lock on the
/// execution row. Then it verifies that the execution is still `RUNNING`,
/// reads `MAX(event_id)`, and appends the `UpdateAdmitted` event. The state
/// check and the insert share that lock. So a concurrent state transition
/// (e.g. `RUNNING → COMPLETED` from the worker) is fully visible before
/// admission proceeds.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] if `exec_id` does not exist.
/// Returns [`crate::error::HarvestError::UpdateRejected`] if the execution is
/// not in the `RUNNING` state.
/// Returns [`crate::error::HarvestError::Database`] on query or insert failure.
///
/// When `metrics` is `Some`, `harvest.update.admitted` is emitted **once,
/// post-commit** (issue #684), labeled by the resolved workflow name and queue.
/// A caller that runs `admit_update_event` inside a larger outer transaction
/// (e.g. `update_with_start`) passes `None`. It emits at its own outer-commit
/// boundary instead, so the metric never fires on a rollback.
///
/// The update `name` is deliberately NOT a label (issue #684). The terminal
/// `harvest.update.completed`/`failed` counters differ. They bound an
/// unregistered name to the `__unregistered__` sentinel, using the
/// handler-not-found result of the workflow. The admission site cannot know
/// whether a name resolves to a handler. Imperative
/// `ctx.register_update_handler` handlers are not known until the workflow
/// executes. So it cannot bound the name without mislabeling legitimate
/// imperatively-registered updates. Dropping the label bounds the cardinality
/// of this counter by construction. Per-name visibility lives on the
/// post-resolution completed/failed/rejected counters.
pub async fn admit_update_event(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    update_id: crate::types::UpdateId,
    name: String,
    input: serde_json::Value,
    metrics: Option<&dyn crate::telemetry::MetricsRecorder>,
) -> HarvestResult<()> {
    admit_update_event_with_codecs(
        conn,
        exec_id,
        update_id,
        name,
        input,
        metrics,
        &DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`admit_update_event`], encoding `UpdateAdmitted.input` through `codecs`
/// (issue #1243).
///
/// # Errors
///
/// Same as [`admit_update_event`].
pub async fn admit_update_event_with_codecs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    update_id: crate::types::UpdateId,
    name: String,
    input: serde_json::Value,
    metrics: Option<&dyn crate::telemetry::MetricsRecorder>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    use crate::models::WorkflowExecution;
    use crate::schema::harvest_workflow_executions;
    use diesel::dsl::max;

    let (workflow_name, queue_name) = Box::pin(
        conn.transaction::<(String, String), crate::error::HarvestError, _>(async |conn| {
            // Acquire a row-level lock so concurrent appenders serialize their
            // MAX(event_id) + INSERT pairs and the state check is consistent.
            let execution: WorkflowExecution = harvest_workflow_executions::table
                .find(exec_id.as_uuid())
                .for_update()
                .select(WorkflowExecution::as_select())
                // A load by primary key has one plan. `first` adds this limit.
                .limit(1)
                .cache_prepared()
                .get_result(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?
                .ok_or_else(|| {
                    crate::error::HarvestError::NotFound(format!("workflow execution {exec_id}"))
                })?;

            // Reject updates submitted while the execution is paused with a
            // dedicated error (issue #383). Updates may admit-and-mutate
            // workflow state. So they are rejected, not silently queued behind
            // the pause. The API layer surfaces that operator intent as a 409.
            if execution.state == "PAUSED" {
                return Err(crate::error::HarvestError::WorkflowPaused(exec_id));
            }

            if execution.state != "RUNNING" {
                return Err(crate::error::HarvestError::UpdateRejected {
                    reason: format!(
                        "workflow {exec_id} is not RUNNING (state: {})",
                        execution.state
                    ),
                });
            }

            let max_id: Option<i32> = harvest_events::table
                .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
                .select(max(harvest_events::event_id))
                .first(conn)
                .await
                .map_err(crate::error::database_error)?;

            let next_id = max_id.map_or(0, |id| id.saturating_add(1));
            let event = WorkflowEvent::UpdateAdmitted {
                update_id,
                name,
                input,
                timestamp: jiff::Timestamp::now(),
            };
            append_events_with_codecs(conn, exec_id, &[event], next_id, codecs).await?;
            Ok((execution.workflow_name, execution.queue_name))
        }),
    )
    .await?;

    // Post-commit: emit harvest.update.admitted exactly once (issue #684).
    if let Some(metrics) = metrics {
        metrics.record_update_admitted(&workflow_name, &queue_name);
    }
    Ok(())
}

/// Take the execution row's `FOR UPDATE` lock, then load history **undecoded**.
///
/// Acquiring the row lock first serialises concurrent event appends (e.g.
/// from a second worker racing on the same task). The transaction that holds
/// the lock owns the right to append the next event batch.
///
/// This is an internal helper. Its one caller is the transactional activity
/// commit path in [`crate::context::ActivityContext::run_transactional`].
///
/// That caller reads only `next_event_id`, to append the inline
/// `ActivityCompleted` at the right position. It never looks at a payload
/// field, so decoding buys it nothing. Decoding would also cost it
/// correctness. It would need the identity registry, which raises
/// `UnknownCodecKey` on the first keyed envelope. That would roll back
/// **every** transactional activity commit on a deployment with a codec
/// configured.
///
/// The name says `undecoded` so a future caller that does want decoded events
/// has to notice it is asking the wrong function. See
/// [`load_history_undecoded`] for the general rule.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when the execution row
/// does not exist, and [`crate::error::HarvestError::Database`] on any other
/// query failure.
pub(crate) async fn lock_and_load_history_undecoded(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<EventHistory> {
    use crate::error::HarvestError;
    use crate::schema::harvest_workflow_executions::dsl;

    // Acquire a row-level lock so concurrent writers serialize around this
    // transaction. The id alone confirms that the row exists.
    dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .for_update()
        .select(dsl::id)
        .first::<uuid::Uuid>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

    load_history_undecoded(conn, exec_id).await
}

/// Load the full event history for a workflow execution, ordered by `event_id`.
///
/// Deserializes each row's `event_data` JSON back into [`WorkflowEvent`].
///
/// The returned [`EventHistory::next_event_id`] is set to one past the last
/// loaded event (or 0 if the history is empty), ready for use with
/// [`append_events()`].
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on connection or query errors, or
/// [`crate::error::HarvestError::Serialization`] if a stored JSON value cannot be deserialized
/// into `WorkflowEvent`.
pub async fn load_history(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<EventHistory> {
    load_history_with_codecs(conn, exec_id, &DEFAULT_PAYLOAD_CODECS).await
}

pub async fn load_history_with_codecs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<EventHistory> {
    use crate::models::HarvestEvent;

    let rows: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    let next_event_id = rows.last().map_or(0, |r| r.event_id.saturating_add(1));

    let events = rows
        .into_iter()
        .map(|row| codecs.decode_event(row.event_data))
        .collect::<Result<Vec<WorkflowEvent>, _>>()?;

    Ok(EventHistory {
        exec_id,
        events,
        next_event_id,
    })
}

/// Load history **without** applying any payload-codec transform (issue #608).
///
/// Each row's `event_data` is deserialized directly into [`WorkflowEvent`].
/// So codec envelopes (`_harvest_codec_envelope`) written by a non-identity
/// codec ride along verbatim as opaque [`serde_json::Value`]s inside the
/// event's payload fields. This is the loader for operator **read surfaces**
/// that apply their own payload policy downstream. History-export redaction
/// replaces payload fields wholesale (envelope included). The issue-#608
/// read-path decoder tolerantly decodes (or marks) each envelope per-field. So
/// the strict identity-only [`load_history`] path must not pre-empt them. That
/// path hard-errors `UnknownPayloadCodec` on the first foreign envelope.
///
/// On an identity-codec deployment no envelopes are ever stored (the identity
/// default encodes payloads as plain JSON), so this returns byte-identical
/// events to [`load_history`].
///
/// **Never use this to feed workflow code** — replay must see decoded
/// plaintext and uses the codec-aware loaders ([`load_history_inflated`] /
/// [`load_history_with_codecs`]).
///
/// There is a second sanctioned use, distinct from the read surfaces above:
/// **id arithmetic**. Some callers read only `next_event_id` (to append at
/// the right position), or match on event *variants* and non-payload fields.
/// Such a caller never looks at a payload, so decoding buys it nothing. It
/// also costs it correctness. A codec-aware read needs a registry the caller
/// may not have. An identity read hard-errors `UnknownCodecKey` on the first
/// keyed envelope. That would fail an append, a cancel, or a diagnostic scan
/// over a payload none of them were going to read. `execution.rs`'s
/// cancel/pause/resume/redrive paths and
/// [`crate::execution::check_and_report_unfinished_handlers`] are this case.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on connection or query
/// errors, or [`crate::error::HarvestError::Serialization`] if a stored JSON
/// value cannot be deserialized into [`WorkflowEvent`].
pub async fn load_history_undecoded(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<EventHistory> {
    use crate::models::HarvestEvent;

    let rows: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    let next_event_id = rows.last().map_or(0, |r| r.event_id.saturating_add(1));

    let events = rows
        .into_iter()
        .map(|row| {
            serde_json::from_value::<WorkflowEvent>(row.event_data)
                .map_err(crate::error::HarvestError::from)
        })
        .collect::<Result<Vec<WorkflowEvent>, _>>()?;

    Ok(EventHistory {
        exec_id,
        events,
        next_event_id,
    })
}

/// [`load_history_undecoded`] that also inflates offloaded payload fields.
///
/// Each offload reference is replaced with the bytes it points at. Codec
/// envelopes stay as they are, so the payloads stay ciphertext. The retention
/// archive uses this (issue #1983). With no offloader, this is
/// [`load_history_undecoded`].
///
/// **Never use this to feed workflow code.** Replay needs decoded plaintext.
///
/// # Errors
///
/// As [`load_history_undecoded`], and a payload-store error when a blob
/// fetch or its checksum check fails.
pub async fn load_history_inflated_undecoded(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
) -> HarvestResult<EventHistory> {
    use crate::models::HarvestEvent;

    let Some(offloader) = offloader else {
        return load_history_undecoded(conn, exec_id).await;
    };

    let rows: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    let next_event_id = rows.last().map_or(0, |r| r.event_id.saturating_add(1));

    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let mut data = row.event_data;
        offloader.inflate_event_value(&mut data).await?;
        events.push(serde_json::from_value::<WorkflowEvent>(data)?);
    }

    Ok(EventHistory {
        exec_id,
        events,
        next_event_id,
    })
}

/// Batched form of [`load_history_undecoded`] for many executions at once.
///
/// One `eq_any` query loads every requested execution's history. This
/// replaces one `load_history_undecoded` call per execution. It shares the
/// same `(workflow_exec_id, event_id)` unique key
/// `load_history_undecoded` relies on. Ordering by that same leading pair
/// lets Postgres serve the whole batch as one ordered index scan. No extra
/// sort node is needed, across every requested execution.
///
/// **Callers with an unbounded `exec_ids` count must chunk it themselves**,
/// and should process and drop each chunk's result before requesting the
/// next. This function holds every decoded history of the ids it is given
/// in memory at once. An unchunked call over an unbounded id list makes
/// peak memory proportional to the sum of every requested history. It is
/// not proportional to any one of them alone.
/// [`execution::check_and_report_unfinished_handlers_batch`] is this
/// function's own chunking caller; its own doc comment records why (review
/// findings on PR #1739).
///
/// An `exec_id` with no rows in `harvest_events` is simply absent from the
/// returned map rather than an error. Every caller of this function already
/// tolerates that outcome for the single-execution case. That case is a
/// workflow with no appended event yet. The batched form preserves the
/// outcome rather than inventing a new error path.
///
/// Same restriction as [`load_history_undecoded`]: **never use this to feed
/// workflow code.** It is for callers that only need `next_event_id` or
/// non-payload structural fields, exactly like the single-execution loader.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on connection or query
/// errors, or [`crate::error::HarvestError::Serialization`] if a stored JSON
/// value cannot be deserialized into [`WorkflowEvent`].
pub async fn load_histories_undecoded_batch(
    conn: &mut AsyncPgConnection,
    exec_ids: &[ExecutionId],
) -> HarvestResult<std::collections::HashMap<ExecutionId, EventHistory>> {
    use crate::models::HarvestEvent;
    use std::collections::HashMap;

    if exec_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let ids: Vec<uuid::Uuid> = exec_ids.iter().map(ExecutionId::as_uuid).collect();

    let rows: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq_any(&ids))
        .order((
            harvest_events::workflow_exec_id.asc(),
            harvest_events::event_id.asc(),
        ))
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    // Grouped by the raw uuid column, not by `ExecutionId`. Reconstructing
    // an `ExecutionId` from an arbitrary row's uuid needs the same
    // string-round-trip `parse()` every other module uses. The shard bits
    // live in a private field, so no cheaper conversion exists outside
    // `types`. Every id this function could possibly need is already
    // sitting in `exec_ids`. Keying by the input values avoids that
    // round-trip entirely.
    let mut grouped: HashMap<uuid::Uuid, Vec<HarvestEvent>> = HashMap::new();
    for row in rows {
        grouped.entry(row.workflow_exec_id).or_default().push(row);
    }

    let mut out = HashMap::with_capacity(exec_ids.len());
    for &exec_id in exec_ids {
        let Some(rows) = grouped.remove(&exec_id.as_uuid()) else {
            continue;
        };
        let next_event_id = rows.last().map_or(0, |r| r.event_id.saturating_add(1));
        let events = rows
            .into_iter()
            .map(|row| {
                serde_json::from_value::<WorkflowEvent>(row.event_data)
                    .map_err(crate::error::HarvestError::from)
            })
            .collect::<Result<Vec<WorkflowEvent>, _>>()?;
        out.insert(
            exec_id,
            EventHistory {
                exec_id,
                events,
                next_event_id,
            },
        );
    }

    Ok(out)
}

/// Load every event of an execution paired with its `harvest_events` row
/// timestamp, ordered by `event_id ASC` (issue #739).
///
/// This is the read-only input loader for the per-execution timeline read model
/// ([`crate::timeline::derive_timeline`]). Each row's `event_data` is decoded
/// directly with `serde_json::from_value`. **No** payload codec is applied
/// (mirroring [`load_history_undecoded`]). The timeline reads only structural
/// fields (ids, names, `attempt`, durations), which payload codecs never
/// encrypt. So a foreign codec envelope inside a payload field is harmless. It
/// must not make the strict identity-only [`load_history`] path hard-error
/// `UnknownPayloadCodec`.
///
/// **Known limitation — unbounded load.** No pagination or `LIMIT`: the *entire*
/// event history is loaded (consistent with replay's full load), even though
/// this is an HTTP-triggerable read surface. A hard cap is deliberately **not**
/// imposed, because a silently-truncated history would make the timeline rollup
/// (busy/wait attribution, slowest step) wrong rather than merely incomplete.
/// The workflow author bounds the history size instead, via continue-as-new
/// discipline (the ≤500-event target). A run that ignores that discipline can
/// accumulate a very large history. It then makes this loader (and the
/// timeline derivation) proportionally expensive. **Never use this for replay
/// or any engine execution path**; it is a read-surface loader only.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on connection or query
/// errors, or [`crate::error::HarvestError::Serialization`] if a stored JSON
/// value cannot be deserialized into [`WorkflowEvent`].
#[cfg(feature = "db")]
pub async fn load_timestamped_history(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<crate::timeline::TimelineEventRow>> {
    use crate::models::HarvestEvent;

    let rows: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    rows.into_iter()
        .map(|row| {
            serde_json::from_value::<WorkflowEvent>(row.event_data)
                .map(|event| crate::timeline::TimelineEventRow {
                    timestamp: row.timestamp,
                    event,
                })
                .map_err(crate::error::HarvestError::from)
        })
        .collect()
}

/// Load a workflow's full event history paired with each event's
/// `harvest_events.timestamp` (issue #690).
///
/// [`WorkflowEvent`] variants carry no timestamp and [`load_history`] discards
/// the per-row `timestamp` column, but read views such as the DAG run graph
/// need per-node `started_at`/`finished_at` timing. This helper loads the
/// [`HarvestEvent`](crate::models::HarvestEvent) rows in `event_id` order and
/// zips each row's `timestamp` with its deserialized event.
///
/// Payloads are deserialized directly (no codec transform), matching
/// [`load_history_undecoded`]: on an identity-codec deployment this is
/// byte-identical to [`load_history`]. The DAG graph classification reads
/// non-payload fields (activity name, error type) plus the error string. It
/// also reads the `details` fingerprint of the `dag_skip:{idx}` marker. That
/// is a payload field, and an opaque codec/offload envelope on a
/// non-identity-codec deployment. The classifier (`dag_graph::has_skip_marker`,
/// issue #690 review) tolerates that opacity. It falls back to the
/// always-clear marker name/index. So this raw (non-decoding) load is correct
/// for the graph view in every deployment.
///
/// **Never use this for replay or any engine execution path** — replay must see
/// codec-decoded plaintext and uses the codec-aware loaders.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on connection or query
/// errors, or [`crate::error::HarvestError::Serialization`] if a stored JSON
/// value cannot be deserialized into [`WorkflowEvent`].
pub async fn load_history_with_timestamps(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<(jiff::Timestamp, WorkflowEvent)>> {
    use crate::models::HarvestEvent;

    let rows: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    rows.into_iter()
        .map(|row| {
            let event = serde_json::from_value::<WorkflowEvent>(row.event_data)
                .map_err(crate::error::HarvestError::from)?;
            Ok((row.timestamp, event))
        })
        .collect()
}

/// Load history, inflating any offloaded payload fields from the configured
/// [`PayloadOffloader`](crate::payload_store::PayloadOffloader) (issue #524).
///
/// When `offloader` is `None` this delegates verbatim to [`load_history`].
/// Otherwise each loaded event is inflated (store fetch + checksum verify)
/// **before** codec decode. That is the inverse of the encode-then-offload
/// write order, so replay sees byte-identical payloads.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError`] on a store `get` failure, checksum
/// mismatch, or deserialization error.
#[cfg(feature = "db")]
pub async fn load_history_inflated(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    codecs: &crate::payload_codec::PayloadCodecs,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
) -> HarvestResult<EventHistory> {
    use crate::models::HarvestEvent;

    let Some(offloader) = offloader else {
        return load_history_with_codecs(conn, exec_id, codecs).await;
    };

    let rows: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    let next_event_id = rows.last().map_or(0, |r| r.event_id.saturating_add(1));

    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let mut data = row.event_data;
        offloader.inflate_event_value(&mut data).await?;
        events.push(codecs.decode_event(data)?);
    }

    Ok(EventHistory {
        exec_id,
        events,
        next_event_id,
    })
}

/// One stored event and its `pg_column_size(event_data)`.
pub(crate) type SizedEventRow = (crate::models::HarvestEvent, i32);

crate::const_sql! {
    /// The stored bytes of one event. A constant fragment keeps the
    /// statement cached (issue #2651).
    StoredBytes: diesel::sql_types::Integer = "pg_column_size(event_data)"
}

/// Load the stored rows of a history, each with its stored bytes.
///
/// The rows stay encoded. [`decode_sized_rows`] decodes them. The split lets
/// the worker send this read in one pipeline with the reads that go with it.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[cfg(feature = "db")]
pub(crate) async fn load_sized_rows(
    shared: &AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<SizedEventRow>> {
    let mut shared = shared;
    harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .select((
            crate::models::HarvestEvent::as_select(),
            crate::cached_stmt::ConstSql::<StoredBytes>::new(),
        ))
        .load(&mut shared)
        .await
        .map_err(crate::error::database_error)
}

/// [`load_sized_rows`] for the events with `event_id >= from_event_id`.
///
/// The upper bound is there for the planner. See
/// [`load_history_since_inflated`].
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[cfg(feature = "db")]
pub(crate) async fn load_sized_rows_since(
    shared: &AsyncPgConnection,
    exec_id: ExecutionId,
    from_event_id: i32,
) -> HarvestResult<Vec<SizedEventRow>> {
    let mut shared = shared;
    harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(harvest_events::event_id.ge(from_event_id))
        .filter(harvest_events::event_id.le(i32::MAX))
        .order(harvest_events::event_id.asc())
        .select((
            crate::models::HarvestEvent::as_select(),
            crate::cached_stmt::ConstSql::<StoredBytes>::new(),
        ))
        .load(&mut shared)
        .await
        .map_err(crate::error::database_error)
}

/// The event id after the last of `rows`, or `from_event_id` with no row.
pub(crate) fn next_id_after(rows: &[SizedEventRow], from_event_id: i32) -> i32 {
    rows.last()
        .map_or(from_event_id, |(row, _)| row.event_id.saturating_add(1))
}

/// Decode loaded rows, and sum their stored bytes (issue #1804).
///
/// `from_event_id` is the next event id when `rows` is empty.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError`] on a store `get` failure, checksum
/// mismatch, or deserialization error.
#[cfg(feature = "db")]
pub(crate) async fn decode_sized_rows(
    exec_id: ExecutionId,
    rows: Vec<SizedEventRow>,
    from_event_id: i32,
    codecs: &crate::payload_codec::PayloadCodecs,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
) -> HarvestResult<(EventHistory, u64)> {
    let next_event_id = next_id_after(&rows, from_event_id);
    let mut bytes = 0_u64;
    let mut events = Vec::with_capacity(rows.len());
    for (row, size) in rows {
        bytes = bytes.saturating_add(u64::try_from(size).unwrap_or(0));
        let mut data = row.event_data;
        if let Some(offloader) = offloader {
            offloader.inflate_event_value(&mut data).await?;
        }
        events.push(codecs.decode_event(data)?);
    }
    Ok((
        EventHistory {
            exec_id,
            events,
            next_event_id,
        },
        bytes,
    ))
}

/// Load only events appended since a known event-id cursor.
///
/// Returns events where `event_id >= from_event_id`, ordered by `event_id ASC`.
/// When the result is empty (no new events), `next_event_id` is set to
/// `from_event_id` so callers can use it as the baseline for the next ingestion.
///
/// This is the delta-load companion to [`load_history`]. On a cache hit, the
/// worker calls it to fetch only the timer-fire / signal events appended since
/// the last suspension. It prepends the cached event snapshot to reconstruct
/// the full history without reading old events from Postgres.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[cfg(feature = "db")]
pub async fn load_history_since(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    from_event_id: i32,
) -> HarvestResult<EventHistory> {
    load_history_since_inflated(conn, exec_id, from_event_id, &DEFAULT_PAYLOAD_CODECS, None).await
}

/// Delta-load companion to [`load_history_inflated`] (issue #524): load events
/// with `event_id >= from_event_id`, inflating offloaded payloads before decode.
///
/// With no `offloader`, no payload is inflated.
///
/// The query has an upper bound that keeps every row. It is there for the
/// planner. A generic plan of one lower bound assumes that a third of the
/// history matches. A resident decision reads one or two new events, so the
/// generic plan then looks worse than a plan with the bind values. Postgres
/// thus planned the statement again on every call. A range with two bounds
/// has a small default estimate, and Postgres keeps the generic plan. See
/// `docs/performance-claim-demand.md`.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError`] on a store `get` failure, checksum
/// mismatch, or deserialization error.
#[cfg(feature = "db")]
pub async fn load_history_since_inflated(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    from_event_id: i32,
    codecs: &crate::payload_codec::PayloadCodecs,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
) -> HarvestResult<EventHistory> {
    use crate::models::HarvestEvent;

    let rows: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(harvest_events::event_id.ge(from_event_id))
        .filter(harvest_events::event_id.le(i32::MAX))
        .order(harvest_events::event_id.asc())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    let next_event_id = rows
        .last()
        .map_or(from_event_id, |r| r.event_id.saturating_add(1));

    let mut events = Vec::with_capacity(rows.len());
    if let Some(offloader) = offloader {
        for row in rows {
            let mut data = row.event_data;
            offloader.inflate_event_value(&mut data).await?;
            events.push(codecs.decode_event(data)?);
        }
    } else {
        for row in rows {
            events.push(codecs.decode_event(row.event_data)?);
        }
    }

    Ok(EventHistory {
        exec_id,
        events,
        next_event_id,
    })
}

/// Load raw `harvest_events` rows for `exec_id` with `id > after_row_id`.
///
/// Returns rows ordered by `id ASC`. The `id` column is the shard-local
/// `BIGSERIAL` primary key. An SSE stream may resume across a shard
/// migration. Its caller must first translate the wire cursor (`event_id`)
/// to this connection's own `id`, via [`row_id_for_event_id`] (issue
/// #1405). `id` itself is never a safe cursor to hand a client, since a
/// migration does not copy it. Pass `-1` for `after_row_id` to load all
/// events.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[cfg(feature = "db")]
pub async fn load_events_after_row_id(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    after_row_id: i64,
    limit: Option<i64>,
) -> HarvestResult<Vec<crate::models::HarvestEvent>> {
    let mut query = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(harvest_events::id.gt(after_row_id))
        .order(harvest_events::id.asc())
        .into_boxed();
    if let Some(n) = limit {
        query = query.limit(n);
    }
    query
        .select(crate::models::HarvestEvent::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Translate a stable per-execution `event_id` to the `harvest_events.id`
/// that names it on `conn`'s database (fresh review, P1 follow-up).
///
/// An SSE resume cursor (`Last-Event-ID`) is a `harvest_events.id` value,
/// local to whichever database currently holds the row. `stage_copy`
/// deliberately does not carry `id` across a shard-rebalance migration.
/// The target assigns fresh values from its own `BIGSERIAL` sequence. A
/// live stream that rebinds to a migrated execution's new shard
/// mid-flight must therefore re-resolve its cursor here before its next
/// [`load_events_after_row_id`] call. Otherwise that call compares the
/// OLD database's `id` against the NEW one's. That silently drops every
/// subsequent event if the target's ids happen to be lower, or replays
/// already-seen history as duplicates if higher. `event_id` is copied
/// byte-for-byte by `stage_copy`, so it is what identifies "the same event"
/// across the move.
///
/// Returns `None` if `exec_id` has no event with this `event_id` on
/// `conn`'s database. That case is normally unreachable once a migration
/// has cut over, since the target holds the whole copied history. It is
/// kept as an explicit `Option` rather than an error. That lets a
/// caller fail open (e.g. resume from the start) instead of tearing
/// down the stream over it.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[cfg(feature = "db")]
pub async fn row_id_for_event_id(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    event_id: i32,
) -> HarvestResult<Option<i64>> {
    harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(harvest_events::event_id.eq(event_id))
        .select(harvest_events::id)
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)
}

/// A single deserialized row from a paged history query.
#[derive(Debug)]
pub struct PagedHistoryEvent {
    /// `harvest_events.id` — the BIGSERIAL row cursor anchor.
    pub id: i64,
    /// Sequential event index within this execution (`event_id` column).
    pub event_id: i32,
    /// Wall-clock timestamp recorded when the event was appended.
    pub timestamp: jiff::Timestamp,
    /// Deserialized workflow event (for structured inspection and pattern matching).
    pub event: crate::event::WorkflowEvent,
    /// Raw adjacently-tagged JSON exactly as stored in `harvest_events.event_data`.
    /// Avoids a round-trip serialize when the caller only needs the wire representation.
    pub raw_event: serde_json::Value,
}

/// Result of a paged history query.
#[derive(Debug)]
pub struct HistoryPage {
    /// The events on this page (at most `limit` entries).
    pub events: Vec<PagedHistoryEvent>,
    /// Opaque cursor to pass as `after` on the next request.  `None` when this
    /// is the last page.
    pub next_cursor: Option<i64>,
    /// Total event count for this execution, ignoring any type filter.
    pub total_events: i64,
    /// Highest `harvest_events.id` for this execution (unfiltered).
    pub last_event_id: i64,
}

/// Returns `true` when a workflow execution with `exec_id` exists in the database.
///
/// Cheaper than [`load_execution`] when only presence needs to be confirmed
/// because it projects only the primary key column.
#[cfg(feature = "db")]
pub async fn check_execution_exists(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> crate::error::HarvestResult<bool> {
    use diesel::dsl::exists;
    diesel::select(exists(
        harvest_workflow_executions::table
            .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid())),
    ))
    .get_result(conn)
    .await
    .map_err(crate::error::database_error)
}

/// Load a page of events for `exec_id`.
///
/// - `after_id`: exclusive lower-bound cursor (`harvest_events.id`).  `None`
///   means start from the first event.
/// - `limit`: maximum number of events to return (1–1000).
/// - `event_types`: if non-empty, only return rows whose `event_type` is in
///   this list.  Unknown type names yield an empty page (not an error).
/// - `include_totals`: when `true`, runs an extra `COUNT`/`MAX` aggregate
///   query to populate `HistoryPage::total_events` and `HistoryPage::last_event_id`.
///   Pass `false` when the caller does not need these fields to save a DB round-trip.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure or if
/// any stored event cannot be decoded.
#[cfg(feature = "db")]
pub async fn load_history_page(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    after_id: Option<i64>,
    limit: i64,
    event_types: &[String],
    include_totals: bool,
) -> crate::error::HarvestResult<HistoryPage> {
    use diesel::dsl::{count_star, max};

    // ── 1. Aggregate query: total events + last id (unfiltered) ──────────────
    // Skipped when the caller does not need totals (e.g. get_workflow bounded view).
    let (total_events, last_event_id) = if include_totals {
        let (total, last): (i64, Option<i64>) = harvest_events::table
            .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
            .select((count_star(), max(harvest_events::id)))
            .first(conn)
            .await
            .map_err(crate::error::database_error)?;
        (total, last.unwrap_or(0))
    } else {
        (0, 0)
    };

    // ── 2. Page query: fetch limit+1 rows to detect next page ────────────────
    let fetch = limit + 1;
    let mut query = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::id.asc())
        .limit(fetch)
        .into_boxed();

    if let Some(after) = after_id {
        query = query.filter(harvest_events::id.gt(after));
    }
    if !event_types.is_empty() {
        query = query.filter(harvest_events::event_type.eq_any(event_types));
    }

    let mut rows: Vec<crate::models::HarvestEvent> = query
        .select(crate::models::HarvestEvent::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    // ── 3. Detect next page using the extra row ───────────────────────────────
    // The caller validates `limit` to [1, MAX_HISTORY_PAGE=1000]. So the usize
    // conversions below are always safe on any supported target.
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let next_cursor = if rows.len() > limit_usize {
        let cursor = rows[limit_usize - 1].id;
        rows.truncate(limit_usize);
        Some(cursor)
    } else {
        None
    };

    // ── 4. Decode events ──────────────────────────────────────────────────────
    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let raw_event = row.event_data.clone();
        let event: crate::event::WorkflowEvent =
            serde_json::from_value(row.event_data).map_err(crate::error::HarvestError::from)?;
        events.push(PagedHistoryEvent {
            id: row.id,
            event_id: row.event_id,
            timestamp: row.timestamp,
            event,
            raw_event,
        });
    }

    Ok(HistoryPage {
        events,
        next_cursor,
        total_events,
        last_event_id,
    })
}

/// Load the direct children of `parent_id` from one shard.
///
/// Callers that need cross-shard discovery should call this once per shard and
/// merge the rows after applying any global ordering/pagination.
///
/// Clone-class note: the filter chain below repeats verbatim in
/// [`load_workflow_children_multi`]. Apply any change to the status, name,
/// cursor, or limit filter to both functions. Each child read shares
/// [`WORKFLOW_CHILD_COLUMNS`] and [`workflow_child_rows`], since
/// [`load_workflow_children_by_id`] made a third copy of them.
///
/// The filter chain has two instances only, introduced together in PR
/// #1183. No missed-fix has occurred on either copy since. The
/// merge-evidence bar (rule of three, or a missed-fix) is not met yet, so
/// that duplication stays.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_workflow_children(
    conn: &mut AsyncPgConnection,
    parent_id: ExecutionId,
    filters: &WorkflowChildFilters,
    depth: u8,
) -> HarvestResult<Vec<WorkflowChildRow>> {
    let mut query = harvest_workflow_executions::table
        .into_boxed()
        .filter(harvest_workflow_executions::parent_id.eq(Some(parent_id.as_uuid())))
        .order((
            harvest_workflow_executions::started_at.desc(),
            harvest_workflow_executions::id.desc(),
        ));

    if !filters.statuses.is_empty() {
        query = query.filter(harvest_workflow_executions::state.eq_any(filters.statuses.clone()));
    }
    if let Some(name) = &filters.workflow_name {
        query = query.filter(harvest_workflow_executions::workflow_name.eq(name.clone()));
    }
    if let Some(cursor) = &filters.cursor {
        query = query.filter(
            harvest_workflow_executions::started_at
                .lt(cursor.started_at.to_diesel())
                .or(harvest_workflow_executions::started_at
                    .eq(cursor.started_at.to_diesel())
                    .and(harvest_workflow_executions::id.lt(cursor.exec_id))),
        );
    }
    if let Some(limit) = filters.limit {
        query = query.limit(limit);
    }

    query
        .select(WORKFLOW_CHILD_COLUMNS)
        .load::<WorkflowChildProjection>(conn)
        .await
        .map_err(crate::error::database_error)
        .map(|rows| workflow_child_rows(rows, depth))
}

#[allow(clippy::too_many_arguments)]
fn workflow_child_row_from_parts(
    id: uuid::Uuid,
    workflow_name: String,
    state: String,
    started_at: jiff::Timestamp,
    completed_at: Option<jiff::Timestamp>,
    error: Option<String>,
    shard_id: i32,
    depth: u8,
    parent_close_policy_str: Option<&str>,
) -> WorkflowChildRow {
    let parent_close_policy =
        parent_close_policy_str.and_then(|s| s.parse::<crate::types::ParentClosePolicy>().ok());
    let await_mode = if parent_close_policy.is_some() {
        AwaitMode::Detached
    } else {
        AwaitMode::Awaited
    };
    WorkflowChildRow {
        exec_id: ExecutionId::from_uuid(id),
        workflow_name,
        status: state,
        started_at,
        completed_at,
        error_summary: summarize_error(error),
        shard_id,
        depth,
        await_mode,
        parent_close_policy,
    }
}

/// Load the direct children of every id in `parent_ids` from one shard, in
/// one `parent_id = ANY($1)` query.
///
/// This is the batched sibling of `load_workflow_children`. A caller walking a
/// traversal *frontier* (the set of parents found at one depth level) calls
/// this once per shard per depth level. It does not call
/// `load_workflow_children` once per *parent* per shard per depth level. For a
/// depth-`D` tree, that costs `O(nodes × shards)` round trips, and this costs
/// `O(D × shards)`. See the "Cross-shard lineage tree
/// loaders" doc comment below for the same argument as applied to
/// `load_workflow_children_batch`. This function mirrors it exactly, except
/// that it returns `WorkflowChildRow` instead of `LineageChildRow`.
/// `WorkflowChildRow` is the flat, non-parent-tagged projection of this
/// endpoint. `LineageChildRow` is the parent-tagged one of the nested `/tree`
/// endpoint. The caller here does not need to know *which* parent in the
/// frontier produced a given child. It needs only the whole next frontier and
/// the whole set of matching rows.
///
/// Returns an empty vec without querying when `parent_ids` is empty.
///
/// Clone-class note: the filter chain below repeats verbatim in
/// [`load_workflow_children`]. Apply any change to the status, name,
/// cursor, or limit filter to both functions. Two instances only,
/// introduced together in PR #1183, so the merge-evidence bar is not met
/// yet. See the note on `load_workflow_children`.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_workflow_children_multi(
    conn: &mut AsyncPgConnection,
    parent_ids: &[uuid::Uuid],
    filters: &WorkflowChildFilters,
    depth: u8,
) -> HarvestResult<Vec<WorkflowChildRow>> {
    if parent_ids.is_empty() {
        return Ok(Vec::new());
    }

    let parents: Vec<uuid::Uuid> = parent_ids.to_vec();
    let mut query = harvest_workflow_executions::table
        .into_boxed()
        .filter(harvest_workflow_executions::parent_id.eq_any(parents))
        .order((
            harvest_workflow_executions::started_at.desc(),
            harvest_workflow_executions::id.desc(),
        ));

    if !filters.statuses.is_empty() {
        query = query.filter(harvest_workflow_executions::state.eq_any(filters.statuses.clone()));
    }
    if let Some(name) = &filters.workflow_name {
        query = query.filter(harvest_workflow_executions::workflow_name.eq(name.clone()));
    }
    if let Some(cursor) = &filters.cursor {
        query = query.filter(
            harvest_workflow_executions::started_at
                .lt(cursor.started_at.to_diesel())
                .or(harvest_workflow_executions::started_at
                    .eq(cursor.started_at.to_diesel())
                    .and(harvest_workflow_executions::id.lt(cursor.exec_id))),
        );
    }
    if let Some(limit) = filters.limit {
        query = query.limit(limit);
    }

    query
        .select(WORKFLOW_CHILD_COLUMNS)
        .load::<WorkflowChildProjection>(conn)
        .await
        .map_err(crate::error::database_error)
        .map(|rows| workflow_child_rows(rows, depth))
}

// ── Cross-shard lineage tree loaders (issue #621) ────────────────────────────
//
// The recursive lineage walk expands a whole *frontier* of parents per level.
// So these helpers take a batch of parent ids (`parent_id = ANY($1)`), not a
// single parent. A depth-`D` tree over `S` shards then costs `O(D × S)` round
// trips. A naive recursion over `load_workflow_children` costs
// `O(nodes × S)`, one query per parent per shard. The batch keeps a
// ~200-node/8-shard tree inside the issue's p95 < 500 ms budget.
//
// Both helpers are shard-local reads; the cross-shard fan-out and the bounded
// walk itself live in the plugin (`autumn-harvest-plugin::lineage`).

/// One execution row in a cross-shard lineage tree (issue #621).
///
/// Distinct from [`WorkflowChildRow`] (the `GET /workflows/{id}/children` read
/// model). A lineage node also carries its own `parent_id`, which nests a flat,
/// cross-shard row set back into a tree. It also carries `workflow_id`, the
/// business key an operator recognises. It deliberately does **not** carry an
/// error summary: the tree is a topology/state map, and a node's failure detail
/// is one `GET /workflows/{id}` away.
#[derive(Debug, Clone)]
pub struct LineageChildRow {
    /// This execution's id.
    pub exec_id: ExecutionId,
    /// The parent this row was discovered through. It is `None` only for a
    /// root, whose `parent_id` column is NULL. The batch loader never returns a
    /// root, so it is populated for every discovered descendant.
    pub parent_id: Option<ExecutionId>,
    /// Registered workflow type name.
    pub workflow_name: String,
    /// Caller-supplied business workflow id.
    pub workflow_id: String,
    /// Raw persisted state (`RUNNING`, `FAILED`, …), matching the `state=`
    /// filter vocabulary of `GET /workflows`.
    pub state: String,
    /// When this execution started.
    pub started_at: jiff::Timestamp,
    /// When this execution reached a terminal state, if it has.
    pub completed_at: Option<jiff::Timestamp>,
    /// Shard this row was read from.
    pub shard_id: i32,
    /// How this child was spawned (awaited vs detached).
    pub await_mode: AwaitMode,
    /// For detached children, the policy applied when the parent closes.
    pub parent_close_policy: Option<crate::types::ParentClosePolicy>,
}

type LineageChildProjection = (
    uuid::Uuid,
    Option<uuid::Uuid>,
    String,
    String,
    String,
    crate::time::sql::SqlTimestamp,
    Option<crate::time::sql::SqlTimestamp>,
    i32,
    Option<String>,
);

/// Load the direct children of **every** parent in `parent_ids` from one shard,
/// in a single query (issue #621).
///
/// Rows are ordered `started_at ASC, id ASC` and capped at `limit`. The
/// ordering is load-bearing, not cosmetic. When the `max_nodes` budget of the
/// walk truncates a level, it keeps the first `N` rows of this order. So the
/// tree an operator sees is stable across retries. It does not vary with the
/// physical row order of Postgres.
///
/// Returns an empty vector without touching the database when `parent_ids` is
/// empty or `limit <= 0`. The walk calls this once per shard per level, and
/// both cases occur naturally (an exhausted node budget, an empty frontier).
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_workflow_children_batch(
    conn: &mut AsyncPgConnection,
    parent_ids: &[uuid::Uuid],
    limit: i64,
) -> HarvestResult<Vec<LineageChildRow>> {
    if parent_ids.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }

    let parents: Vec<uuid::Uuid> = parent_ids.to_vec();
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq_any(parents))
        .order((
            harvest_workflow_executions::started_at.asc(),
            harvest_workflow_executions::id.asc(),
        ))
        .limit(limit)
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::parent_id,
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::workflow_id,
            harvest_workflow_executions::state,
            harvest_workflow_executions::started_at,
            harvest_workflow_executions::completed_at,
            harvest_workflow_executions::shard_id,
            harvest_workflow_executions::parent_close_policy,
        ))
        .load::<LineageChildProjection>(conn)
        .await
        .map_err(crate::error::database_error)
        .map(|rows| rows.into_iter().map(lineage_child_row_from_parts).collect())
}

fn lineage_child_row_from_parts(parts: LineageChildProjection) -> LineageChildRow {
    let (
        id,
        parent_id,
        workflow_name,
        workflow_id,
        state,
        started_at,
        completed_at,
        shard_id,
        parent_close_policy_str,
    ) = parts;
    let parent_close_policy = parent_close_policy_str
        .as_deref()
        .and_then(|s| s.parse::<crate::types::ParentClosePolicy>().ok());
    // A detached child is exactly one that carries a parent-close policy; an
    // awaited child's column is NULL. Same derivation as
    // `workflow_child_row_from_parts`, kept in lockstep with it.
    let await_mode = if parent_close_policy.is_some() {
        AwaitMode::Detached
    } else {
        AwaitMode::Awaited
    };
    LineageChildRow {
        exec_id: ExecutionId::from_uuid(id),
        parent_id: parent_id.map(ExecutionId::from_uuid),
        workflow_name,
        workflow_id,
        state,
        started_at: started_at.to_jiff(),
        completed_at: completed_at.map(crate::time::sql::SqlTimestamp::to_jiff),
        shard_id,
        await_mode,
        parent_close_policy,
    }
}

/// Bounded existence probe: of the given `parent_ids`, which ones have at least
/// one child on this shard? (issue #621)
///
/// This is what lets a truncated lineage walk name **precisely** the nodes whose
/// subtrees were dropped, instead of conservatively naming every unexpanded
/// leaf. A false positive would send an operator chasing a subtree that does
/// not exist. So the walk pays one extra `SELECT DISTINCT` per shard to stay
/// honest.
///
/// The result is `DISTINCT`, so a parent with 500 children contributes one id.
/// The dropped-subtree list of the response is bounded by frontier size, not by
/// child count.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_parents_with_children(
    conn: &mut AsyncPgConnection,
    parent_ids: &[uuid::Uuid],
) -> HarvestResult<Vec<uuid::Uuid>> {
    if parent_ids.is_empty() {
        return Ok(Vec::new());
    }

    let parents: Vec<uuid::Uuid> = parent_ids.to_vec();
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq_any(parents))
        .select(harvest_workflow_executions::parent_id)
        .distinct()
        .load::<Option<uuid::Uuid>>(conn)
        .await
        .map_err(crate::error::database_error)
        .map(|rows| rows.into_iter().flatten().collect())
}

/// Bounded existence probe against **retained summaries**: which of the given
/// `parent_ids` have a demoted child on this shard? (issues #621, #752)
///
/// "Demoted" means the child now lives only in `harvest_execution_summaries`.
/// Tiered summary retention is opt-in. When it is on, a *terminal* child is
/// independently retention-eligible. It can be demoted into a summary, and its
/// `harvest_workflow_executions` row deleted, while its long-running parent is
/// still live. [`load_workflow_children_batch`] reads only the executions
/// table. So such a child, and everything beneath it, is invisible to a
/// lineage walk. Without this probe, a `FAILED` demoted child would produce a
/// tree that reports itself complete. The bounds machinery of the walk exists
/// to prevent precisely that silent omission.
///
/// Retention deliberately preserves `harvest_execution_summaries.parent_id` for
/// exactly this case. It skips the terminal-child `parent_id` null-out when
/// summary retention is enabled. The cascade of [`crate::erase`] already
/// unions both tables on it. This is the read-side counterpart.
///
/// Returns only the *nearest live ancestors* of omitted lineage. The children
/// of a summary child are not enumerated. The useful signal is the live node
/// that an operator can act from. That also keeps the probe a single
/// `DISTINCT` per shard.
///
/// When summary retention is disabled (the default) the table is empty and this
/// returns nothing, so the walk is unaffected.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_parents_with_summary_children(
    conn: &mut AsyncPgConnection,
    parent_ids: &[uuid::Uuid],
) -> HarvestResult<Vec<uuid::Uuid>> {
    if parent_ids.is_empty() {
        return Ok(Vec::new());
    }

    let parents: Vec<uuid::Uuid> = parent_ids.to_vec();
    harvest_execution_summaries::table
        .filter(harvest_execution_summaries::parent_id.eq_any(parents))
        .select(harvest_execution_summaries::parent_id)
        .distinct()
        .load::<Option<uuid::Uuid>>(conn)
        .await
        .map_err(crate::error::database_error)
        .map(|rows| rows.into_iter().flatten().collect())
}

/// One cross-shard child of a parent on this shard whose start the relay has
/// not run yet.
///
/// The parent writes the relay row with its `ChildWorkflowStarted` event.
/// No shard holds a row of the child until the relay creates it on its
/// target shard. A lineage read shows the relay row in the meantime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingCrossShardStart {
    /// The id of the child. The relay creates the child under it.
    pub child_exec_id: uuid::Uuid,
    /// The parent, on this shard.
    pub parent_exec_id: uuid::Uuid,
    /// The workflow type of the child.
    pub workflow_name: String,
    /// The shard that the relay creates the child on.
    pub target_shard: i32,
    /// The close policy of a detached child. An awaited child has none.
    pub parent_close_policy: Option<String>,
    /// When the parent recorded the child.
    pub created_at: jiff::Timestamp,
}

/// The SQL types of one [`PendingCrossShardStart`] row.
type PendingCrossShardStartSql = (
    diesel::sql_types::Uuid,
    diesel::sql_types::Uuid,
    diesel::sql_types::Text,
    diesel::sql_types::Integer,
    diesel::sql_types::Nullable<diesel::sql_types::Text>,
    diesel::sql_types::Timestamptz,
);

/// The read of [`load_pending_cross_shard_starts`], unsent.
///
/// The order is total: `child_exec_id` is the key of the table. So a
/// `LIMIT` cuts the same rows on each read.
fn pending_cross_shard_starts_query(
    parents: Vec<uuid::Uuid>,
    limit: Option<i64>,
) -> crate::schema::harvest_cross_shard_children::BoxedQuery<
    'static,
    diesel::pg::Pg,
    PendingCrossShardStartSql,
> {
    use crate::schema::harvest_cross_shard_children as relay;

    let query = relay::table
        .filter(relay::status.eq(crate::shard::CrossShardChildStatus::PendingStart.as_db_str()))
        .filter(relay::parent_exec_id.eq_any(parents))
        .order((relay::created_at.asc(), relay::child_exec_id.asc()))
        .select((
            relay::child_exec_id,
            relay::parent_exec_id,
            relay::workflow_name,
            relay::target_shard,
            relay::parent_close_policy,
            relay::created_at,
        ))
        .into_boxed();
    match limit {
        Some(limit) => query.limit(limit),
        None => query,
    }
}

/// Load the cross-shard children of `parent_ids` on this shard whose start
/// the relay has not run yet, oldest record first, at most `limit`.
///
/// A tree read passes its fetch window as `limit`. A parent with a large
/// relay backlog then costs the read one window, not the whole backlog.
///
/// The index `idx_harvest_cross_shard_children_parent` serves the parent
/// filter, so the read visits the relay rows of `parent_ids` only. The
/// SQLite schema has the same index.
///
/// Returns an empty vector without a query when `parent_ids` is empty or
/// `limit` is not positive.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_pending_cross_shard_starts(
    conn: &mut AsyncPgConnection,
    parent_ids: &[uuid::Uuid],
    limit: Option<i64>,
) -> HarvestResult<Vec<PendingCrossShardStart>> {
    if parent_ids.is_empty() || limit.is_some_and(|limit| limit <= 0) {
        return Ok(Vec::new());
    }

    pending_cross_shard_starts_query(parent_ids.to_vec(), limit)
        .load::<(
            uuid::Uuid,
            uuid::Uuid,
            String,
            i32,
            Option<String>,
            crate::time::sql::SqlTimestamp,
        )>(conn)
        .await
        .map_err(crate::error::database_error)
        .map(|rows| rows.into_iter().map(pending_cross_shard_start).collect())
}

/// One window of the relay rows of a children page.
///
/// A children page lists its rows newest start first. A relay row stands in
/// with its record time and its child id. The plugin lineage module sets
/// these fields from the page, as it does for SQLite.
#[derive(Debug, Clone)]
pub struct PendingCrossShardStartPage {
    /// The workflow type of each row, if the page filters by type.
    pub workflow_name: Option<String>,
    /// Each row comes before this key: an earlier record time, or the same
    /// time and a lower child id.
    pub before: Option<WorkflowChildCursor>,
    /// The most rows of the window.
    pub limit: i64,
}

/// The read of [`load_pending_cross_shard_starts_page`], unsent.
///
/// The order is the order of a children page, and it is total. So the key
/// of the last row starts the next window.
fn pending_cross_shard_starts_page_query(
    parents: Vec<uuid::Uuid>,
    page: &PendingCrossShardStartPage,
) -> crate::schema::harvest_cross_shard_children::BoxedQuery<
    'static,
    diesel::pg::Pg,
    PendingCrossShardStartSql,
> {
    use crate::schema::harvest_cross_shard_children as relay;

    let mut query = relay::table
        .filter(relay::status.eq(crate::shard::CrossShardChildStatus::PendingStart.as_db_str()))
        .filter(relay::parent_exec_id.eq_any(parents))
        .order((relay::created_at.desc(), relay::child_exec_id.desc()))
        .select((
            relay::child_exec_id,
            relay::parent_exec_id,
            relay::workflow_name,
            relay::target_shard,
            relay::parent_close_policy,
            relay::created_at,
        ))
        .limit(page.limit)
        .into_boxed();
    if let Some(name) = &page.workflow_name {
        query = query.filter(relay::workflow_name.eq(name.clone()));
    }
    if let Some(before) = &page.before {
        query = query.filter(
            relay::created_at
                .lt(before.started_at.to_diesel())
                .or(relay::created_at
                    .eq(before.started_at.to_diesel())
                    .and(relay::child_exec_id.lt(before.exec_id))),
        );
    }
    query
}

/// Load one window of the cross-shard children of `parent_ids` on this
/// shard whose start the relay has not run yet. The order is the order of
/// a children page. See [`PendingCrossShardStartPage`].
///
/// A parent with a large relay backlog costs a children page one window
/// of rows, not the whole backlog.
///
/// Returns an empty vector without a query when `parent_ids` is empty or
/// the limit is not positive.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_pending_cross_shard_starts_page(
    conn: &mut AsyncPgConnection,
    parent_ids: &[uuid::Uuid],
    page: &PendingCrossShardStartPage,
) -> HarvestResult<Vec<PendingCrossShardStart>> {
    if parent_ids.is_empty() || page.limit <= 0 {
        return Ok(Vec::new());
    }

    pending_cross_shard_starts_page_query(parent_ids.to_vec(), page)
        .load::<(
            uuid::Uuid,
            uuid::Uuid,
            String,
            i32,
            Option<String>,
            crate::time::sql::SqlTimestamp,
        )>(conn)
        .await
        .map_err(crate::error::database_error)
        .map(|rows| rows.into_iter().map(pending_cross_shard_start).collect())
}

/// A [`PendingCrossShardStart`] from the columns of its row.
fn pending_cross_shard_start(
    (child_exec_id, parent_exec_id, workflow_name, target_shard, parent_close_policy, created_at): (
        uuid::Uuid,
        uuid::Uuid,
        String,
        i32,
        Option<String>,
        crate::time::sql::SqlTimestamp,
    ),
) -> PendingCrossShardStart {
    PendingCrossShardStart {
        child_exec_id,
        parent_exec_id,
        workflow_name,
        target_shard,
        parent_close_policy,
        created_at: created_at.to_jiff(),
    }
}

/// The child rows of the runs of `exec_ids` that this shard holds, in one
/// query, at depth 0.
///
/// A children page reads the run of each unlisted relay row from the
/// target shard of its child. The relay can create a child after the
/// child read of its shard.
///
/// Returns an empty vector without a query when `exec_ids` is empty.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_workflow_children_by_id(
    conn: &mut AsyncPgConnection,
    exec_ids: &[uuid::Uuid],
) -> HarvestResult<Vec<WorkflowChildRow>> {
    if exec_ids.is_empty() {
        return Ok(Vec::new());
    }
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq_any(exec_ids.to_vec()))
        .select(WORKFLOW_CHILD_COLUMNS)
        .load::<WorkflowChildProjection>(conn)
        .await
        .map_err(crate::error::database_error)
        .map(|rows| workflow_child_rows(rows, 0))
}

/// The ids of `exec_ids` that this shard holds a run of, in one query.
///
/// A lineage tree level asks the target shard of each relay row that its
/// window does not list whether the relay created the child already. One
/// query per target shard replaces one query per row. A children page reads
/// whole rows with [`load_workflow_children_by_id`] instead.
///
/// Returns an empty vector without a query when `exec_ids` is empty.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_existing_execution_ids(
    conn: &mut AsyncPgConnection,
    exec_ids: &[uuid::Uuid],
) -> HarvestResult<Vec<uuid::Uuid>> {
    if exec_ids.is_empty() {
        return Ok(Vec::new());
    }
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq_any(exec_ids.to_vec()))
        .select(harvest_workflow_executions::id)
        .load::<uuid::Uuid>(conn)
        .await
        .map_err(crate::error::database_error)
}

/// The parents of `parent_ids` with at least one cross-shard child on this
/// shard whose start the relay has not run yet.
///
/// The leaf probe of a tree read needs only the parents. The result is
/// `DISTINCT`, so it is bounded by `parent_ids`, not by the relay backlog.
///
/// Returns an empty vector without a query when `parent_ids` is empty.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn load_parents_with_pending_cross_shard_starts(
    conn: &mut AsyncPgConnection,
    parent_ids: &[uuid::Uuid],
) -> HarvestResult<Vec<uuid::Uuid>> {
    use crate::schema::harvest_cross_shard_children as relay;

    if parent_ids.is_empty() {
        return Ok(Vec::new());
    }

    let parents: Vec<uuid::Uuid> = parent_ids.to_vec();
    relay::table
        .filter(relay::status.eq(crate::shard::CrossShardChildStatus::PendingStart.as_db_str()))
        .filter(relay::parent_exec_id.eq_any(parents))
        .select(relay::parent_exec_id)
        .distinct()
        .load::<uuid::Uuid>(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Merge-patch the `search_attrs` JSONB column for a workflow execution.
///
/// `Some(value)` entries in `patch` overwrite the stored key; `None` entries
/// remove the key. Keys absent from `patch` are preserved. The update is done
/// as an atomic read-modify-write within the caller's transaction context so
/// concurrent same-execution updates (which the task queue serialises) do not
/// race.
pub async fn update_search_attrs<S: std::hash::BuildHasher + Sync>(
    conn: &mut AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    patch: &std::collections::HashMap<String, Option<serde_json::Value>, S>,
) -> HarvestResult<()> {
    use crate::schema::harvest_workflow_executions::dsl;

    if patch.is_empty() {
        return Ok(());
    }

    // Read the current value to apply the merge in Rust. Workflow tasks are
    // serialised per-execution by SKIP LOCKED, so no TOCTOU risk.
    let current: Option<serde_json::Value> = dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .select(dsl::search_attrs)
        .first::<Option<serde_json::Value>>(conn)
        .await
        .map_err(crate::error::database_error)?;

    let mut merged: serde_json::Map<String, serde_json::Value> = match current {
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

    let new_attrs = serde_json::Value::Object(merged);

    diesel::update(dsl::harvest_workflow_executions.find(exec_id.as_uuid()))
        .set(dsl::search_attrs.eq(Some(new_attrs)))
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    // A cycle can change search attributes and append no event, for example
    // when it then parks on a signal wait. Search attributes are list filters
    // (issue #1982), so a zero-count wake tells live list views to fetch.
    crate::notify::notify_workflow_events_appended(
        conn,
        exec_id.as_uuid(),
        0,
        "SearchAttributesUpserted",
    )
    .await
}

/// Overwrite `current_details` on the execution row (issue #473).
///
/// Called by the worker after each execution cycle when the workflow author
/// called `ctx.set_current_details(...)` during live (non-replay) execution.
/// Uses a simple overwrite. The application layer enforces last-write-wins
/// (and empty-string-clears, issue #593) via
/// `worker::latest_current_details_update`. That function resolves the
/// command list to the single effective write before this one is called.
///
/// `details = None` clears the column to SQL `NULL` (the workflow called
/// `set_current_details("")`); `details = Some(s)` sets it to `s`.
pub async fn update_current_details(
    conn: &mut AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    details: Option<&str>,
) -> crate::error::HarvestResult<()> {
    use crate::schema::harvest_workflow_executions::dsl;

    diesel::update(dsl::harvest_workflow_executions.find(exec_id.as_uuid()))
        .set(SetExt(
            harvest_workflow_executions_ext::current_details.eq(details),
        ))
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Durable per-execution workflow logs (issue #790)
// ---------------------------------------------------------------------------

/// `seq` reserved for the per-execution truncation marker (issue #790).
///
/// `i64::MAX` sorts strictly after every real line. A real `seq` is a **call
/// ordinal** (the Nth `ctx.log_*` call of this run). So a workflow would have
/// to make ~2^63 log calls in one execution to reach it. The per-execution
/// line cap and the in-memory enqueue bound stop storing long before that.
/// The ordering key itself pins the marker last. So there is no extra column
/// and no special case in the read path: the marker is just the final line.
pub const WORKFLOW_LOG_TRUNCATION_SEQ: i64 = i64::MAX;

/// Message stored on the truncation marker row.
pub const WORKFLOW_LOG_TRUNCATION_MESSAGE: &str =
    "[harvest] per-execution log cap reached; subsequent lines were dropped";

/// One log line to persist, as resolved from the drained command list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowLogLine {
    /// Deterministic logical-position identity; the dedup + ordering key.
    pub seq: i64,
    /// `"info"` / `"warn"` / `"error"`.
    pub level: &'static str,
    /// The author's message (already byte-capped by the context).
    pub message: String,
}

/// The admission read of [`append_workflow_logs`] (issue #2872).
///
/// One statement probes the marker and reads the stored line count. The
/// count is one row of `harvest_workflow_log_counts`, which triggers keep
/// exact. When a run has no counter row, the read counts the stored lines of
/// the run instead. The next insert of the run then adds the row. The batch
/// check reads one index entry per line of the batch. `CASE` and `COALESCE`
/// skip each read that they do not need, so a truncated run pays for the
/// probe only. `OFFSET 0` stops the planner from inlining `m`, so the marker
/// probe runs once.
const WORKFLOW_LOG_ADMISSION_SQL: &str = "\
SELECT m.truncated, \
       CASE WHEN m.truncated THEN 0::BIGINT ELSE \
           COALESCE(harvest_workflow_log_lines($1), \
                    (SELECT count(*) FROM harvest_workflow_logs \
                      WHERE workflow_exec_id = $1 AND seq <> $2)) \
         - (SELECT count(*) FROM harvest_workflow_logs \
             WHERE workflow_exec_id = $1 AND seq <> $2 AND seq = ANY($3)) \
       END AS existing \
  FROM (SELECT EXISTS (SELECT 1 FROM harvest_workflow_logs \
                        WHERE workflow_exec_id = $1 AND seq = $2) AS truncated \
        OFFSET 0) m";

/// The row of [`WORKFLOW_LOG_ADMISSION_SQL`].
#[derive(diesel::QueryableByName)]
struct WorkflowLogAdmission {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    truncated: bool,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    existing: i64,
}

/// Append durable workflow log lines, enforcing the per-execution cap.
///
/// **Exactly-once (issue #790 AC2).** Every row is inserted with
/// `ON CONFLICT DO NOTHING` against the unique `(workflow_exec_id, seq)` index.
/// Replay-suppression alone is not sufficient. A decision cycle that logs and
/// then parks can be re-driven at an *unchanged* history position. Examples are
/// a spurious wake, or a cycle whose persist rolled back. At that position,
/// `is_replaying()` is still false and the line is emitted again. Because
/// `seq` is a deterministic function of that position, the re-emitted line
/// collides and is collapsed.
///
/// **Bounded volume (AC4) — drop-newest.** Once the execution holds `max_lines`
/// real lines, further lines are dropped. A single terminal truncation marker
/// (`WORKFLOW_LOG_TRUNCATION_SEQ`) is recorded instead, so the loss is visible,
/// not silent. Drop-newest keeps the start of the run, where the setup and
/// branch decisions of a workflow are. It costs one read of a counter row
/// per decision cycle (issue #2872), not a `DELETE` per line.
///
/// **The marker is terminal.** Once it exists the gate stays shut: a later
/// batch is rejected even if `max_lines` has since been RAISED. This is not
/// hypothetical. `max_lines` is per-worker-process config. So on a rolling
/// deployment, a run can truncate under the cap of an old worker. Its next
/// decision cycle can then go to a new worker with a larger cap. Re-deciding
/// admission against the current policy would store a line *after* the one
/// that was dropped. That leaves a hole in the stored prefix, and a marker
/// whose "subsequent lines were dropped" claim is false. Latching keeps the
/// stored rows a contiguous prefix of the run and keeps the marker honest. The
/// already-dropped lines are unrecoverable either way, so re-opening the gate
/// buys nothing.
///
/// Rejecting a post-marker batch wholesale loses nothing. Every line in such a
/// batch is either already stored, or was deliberately dropped. `ON CONFLICT DO
/// NOTHING` would have collapsed a stored line.
///
/// Returns the number of real (non-marker) rows **actually inserted** — the
/// affected-row count from the INSERT, not the number offered. A re-driven
/// cycle whose rows are all collapsed by the conflict clause therefore returns
/// `0`, which is the honest answer: nothing was written.
pub async fn append_workflow_logs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    lines: &[WorkflowLogLine],
    max_lines: u32,
) -> HarvestResult<usize> {
    use crate::schema::harvest_workflow_logs::dsl;

    if lines.is_empty() {
        return Ok(0);
    }

    // The marker latches the cap decision (see the doc comment). Once it is
    // present, no previously unseen line is admitted, whatever `max_lines`
    // says now. The read checks it first, so a raised cap cannot re-open the
    // gate on a rolling deployment.
    //
    // `existing` counts only the real lines that this batch does NOT re-offer.
    // Two exclusions, each load-bearing:
    //   * the marker, so its own presence can never push the count over the
    //     cap and trigger truncation accounting again; and
    //   * the seqs of this batch (issue #790 review). A re-drive mints the same
    //     seqs at the same position. Those rows are ALREADY stored, and
    //     `ON CONFLICT DO NOTHING` collapses them. A count of them would charge
    //     the lines of the cycle to the budget twice. It would fire the marker
    //     on a run that dropped nothing. The marker exists to rule out exactly
    //     that false alarm.
    let batch_seqs: Vec<i64> = lines.iter().map(|line| line.seq).collect();
    let admission: WorkflowLogAdmission = diesel::sql_query(WORKFLOW_LOG_ADMISSION_SQL)
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::BigInt, _>(WORKFLOW_LOG_TRUNCATION_SEQ)
        .bind::<diesel::sql_types::Array<diesel::sql_types::BigInt>, _>(&batch_seqs)
        .cache_prepared()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    if admission.truncated {
        return Ok(0);
    }
    let existing = admission.existing;

    let remaining = i64::from(max_lines).saturating_sub(existing).max(0);
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let admit = (remaining as usize).min(lines.len());

    // Keep the affected-row count (issue #790). On the re-drive path the
    // conflict clause collapses rows that are already stored, so `admit`
    // counts what was OFFERED, not what landed.
    let inserted = if admit > 0 {
        let rows: Vec<crate::models::NewHarvestWorkflowLog> = lines[..admit]
            .iter()
            .map(|line| crate::models::NewHarvestWorkflowLog {
                workflow_exec_id: exec_id.as_uuid(),
                seq: line.seq,
                level: line.level.to_string(),
                message: line.message.clone(),
            })
            .collect();
        diesel::insert_into(dsl::harvest_workflow_logs)
            .values(&rows)
            .on_conflict((dsl::workflow_exec_id, dsl::seq))
            .do_nothing()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?
    } else {
        0
    };

    // A line that is not admitted is dropped. Record the marker exactly once.
    //
    // This condition MUST stay on `admit`, never on `inserted`. A re-drive
    // offers rows that are already stored. So `inserted` is 0 while nothing was
    // dropped at all. A gate on it would stamp a truncation marker on every
    // re-driven cycle. It would tell an operator that a healthy run had lost
    // lines.
    if admit < lines.len() {
        diesel::insert_into(dsl::harvest_workflow_logs)
            .values(crate::models::NewHarvestWorkflowLog {
                workflow_exec_id: exec_id.as_uuid(),
                seq: WORKFLOW_LOG_TRUNCATION_SEQ,
                level: "warn".to_string(),
                message: WORKFLOW_LOG_TRUNCATION_MESSAGE.to_string(),
            })
            .on_conflict((dsl::workflow_exec_id, dsl::seq))
            .do_nothing()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }

    Ok(inserted)
}

/// Read filters for one page of an execution's durable log lines (issue #790).
///
/// Mirrors the `ScheduleRunQuery` params-struct precedent so the HTTP layer has
/// one thing to build and the signature stays extensible.
#[derive(Debug, Clone, Default)]
pub struct WorkflowLogQuery<'a> {
    /// Exclusive keyset cursor: the previous page's last `seq`.
    pub after_seq: Option<i64>,
    /// Wall-clock lower bound on `occurred_at` (exclusive). Independent of
    /// `after_seq`; both may be set and are `AND`ed.
    pub since: Option<jiff::Timestamp>,
    /// Level allow-list. Empty means "all levels".
    pub levels: &'a [&'a str],
    /// Page size. The caller is responsible for clamping it.
    pub limit: i64,
}

/// Load one page of an execution's durable log lines, in emission order.
///
/// Ordering is by `seq`, the deterministic emission order -- **not** by
/// `occurred_at`, which is wall-clock and can be non-monotonic across workers.
/// `since` is offered as a convenience bound only; pagination must use
/// `after_seq`.
pub async fn load_workflow_logs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    query: &WorkflowLogQuery<'_>,
) -> HarvestResult<Vec<crate::models::HarvestWorkflowLog>> {
    use crate::schema::harvest_workflow_logs::dsl;

    let mut q = dsl::harvest_workflow_logs
        .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
        .into_boxed();
    if let Some(after) = query.after_seq {
        q = q.filter(dsl::seq.gt(after));
    }
    if let Some(since) = query.since {
        q = q.filter(dsl::occurred_at.gt(since.to_diesel()));
    }
    if !query.levels.is_empty() {
        // The truncation marker is a `warn` row, so a `?level=warn` filter
        // naturally still surfaces it; other filters correctly hide it.
        q = q.filter(dsl::level.eq_any(query.levels.to_vec()));
    }
    q.order(dsl::seq.asc())
        .limit(query.limit)
        .select(crate::models::HarvestWorkflowLog::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Count an execution's **real** durable log lines, across all levels.
///
/// The synthetic truncation marker is excluded, matching the accounting in
/// [`append_workflow_logs`]. It is engine bookkeeping, not an author line. A
/// count of it would make a capped execution report `max_lines + 1`. That
/// breaks the `total_lines <= max_lines` invariant exactly on the runs an
/// operator most likely inspects. A separate probe for the marker reports
/// whether a run was truncated.
pub async fn count_workflow_logs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<i64> {
    use crate::schema::harvest_workflow_logs::dsl;

    dsl::harvest_workflow_logs
        .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(dsl::seq.ne(WORKFLOW_LOG_TRUNCATION_SEQ))
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Delete every durable log line for an execution (issue #790 × issue #495).
///
/// Called by the targeted PII-erasure path. An author's log messages are
/// free-form text that can carry personal data. So an erasure of the payloads
/// of an execution must erase its logs too. Returns the number of rows removed.
pub async fn delete_workflow_logs(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<usize> {
    use crate::schema::harvest_workflow_logs::dsl;

    diesel::delete(dsl::harvest_workflow_logs.filter(dsl::workflow_exec_id.eq(exec_id.as_uuid())))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)
}

// ── Durable workflow output streams (issue #1974) ───────────────────────────

/// The durable stream chunk and its marker offset. Both backends share them.
pub use crate::progress::{DURABLE_STREAM_TRUNCATION_OFFSET, DurableStreamChunk};

/// Rows in one `INSERT` of [`append_stream_chunks`].
///
/// Postgres allows 65,535 bind parameters in one statement. Each row binds
/// three, so 1,000 rows stay well below the limit.
const STREAM_CHUNK_INSERT_BATCH: usize = 1_000;

/// Store a cycle's durable stream chunks (issue #1974).
///
/// The caller runs this in the persist transaction, so the chunks commit
/// with the cycle or not at all.
///
/// [`crate::progress::plan_stream_append`] holds the backend-neutral rules:
/// keep-first dedup, the monotonic offset rule and the cap with its latched
/// marker. `ON CONFLICT DO NOTHING` on
/// `(workflow_exec_id, stream_offset)` backs up the keep-first rule.
///
/// **Serialized.** An advisory lock on the run orders overlapping writers,
/// such as a stale worker after a lease reclaim. The second writer reads the
/// first writer's rows, so the rule and the cap hold across both.
///
/// **Atomic.** All statements run in one transaction, or in a savepoint
/// inside the caller's transaction. A failed batch leaves no earlier batch
/// behind, also on a bare connection.
///
/// Returns the number of real chunks that this call inserted.
///
/// # Errors
///
/// Returns [`HarvestError::ShardFenced`] if the DR fence rejects this
/// process. Returns [`HarvestError::Database`] if a statement fails.
pub async fn append_stream_chunks(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    chunks: &[DurableStreamChunk],
    max_chunks: u32,
) -> HarvestResult<usize> {
    if chunks.is_empty() {
        return Ok(0);
    }
    Box::pin(
        conn.transaction::<usize, crate::error::HarvestError, _>(async |c| {
            append_stream_chunks_in_tx(c, exec_id, chunks, max_chunks).await
        }),
    )
    .await
}

/// The body of [`append_stream_chunks`]. The caller holds the transaction.
async fn append_stream_chunks_in_tx(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    chunks: &[DurableStreamChunk],
    max_chunks: u32,
) -> HarvestResult<usize> {
    use crate::schema::harvest_stream_chunks::dsl;

    // Cross-region DR fence (see `replication::assert_fence`). It runs in this
    // transaction, so a fence cannot commit between the check and the insert.
    // The inline paths call this on a bare connection, so the check is here.
    crate::replication::assert_fence(conn, exec_id.shard()).await?;

    // Serialize with a terminal write and with PII erasure. Both hold the
    // run's row `FOR UPDATE`, so this `FOR KEY SHARE` read waits for them.
    // A terminal run takes no chunk: a reader of a terminal run sends
    // `event: end`, so a later chunk would never reach it. An erased run is
    // terminal too, so a stale write cannot restore erased output. The normal
    // terminal cycle writes its chunks before its outcome, in one transaction.
    let row: Option<(String, serde_json::Value)> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid()))
        .select((
            harvest_workflow_executions::state,
            harvest_workflow_executions::input,
        ))
        .for_key_share()
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    if row.as_ref().is_some_and(|(state, input)| {
        crate::erase::is_terminal_state(state) || crate::erase::execution_input_is_erased(input)
    }) {
        return Ok(0);
    }

    // `FOR KEY SHARE` does not conflict with itself, so two overlapping
    // appends for one run could read the same stored rows. Each could then
    // admit offsets below the other's, or pass the cap together. A
    // transaction-scoped advisory lock on the run orders the reads and the
    // inserts below. A terminal write does not take it, so no cycle forms.
    diesel::sql_query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind::<diesel::sql_types::Text, _>(format!("harvest_stream_chunks:{}", exec_id.as_uuid()))
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    let truncated: bool = diesel::select(diesel::dsl::exists(
        dsl::harvest_stream_chunks
            .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
            .filter(dsl::stream_offset.eq(DURABLE_STREAM_TRUNCATION_OFFSET)),
    ))
    .get_result(conn)
    .await
    .map_err(crate::error::database_error)?;
    if truncated {
        return Ok(0);
    }

    // The planner holds the append rules. The marker is not a real offset,
    // so the bounds read leaves it out.
    let (lowest, highest): (Option<i64>, Option<i64>) = dsl::harvest_stream_chunks
        .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(dsl::stream_offset.lt(DURABLE_STREAM_TRUNCATION_OFFSET))
        .select((
            diesel::dsl::min(dsl::stream_offset),
            diesel::dsl::max(dsl::stream_offset),
        ))
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    let stored = crate::progress::StoredStreamChunks {
        lowest,
        highest,
        truncated,
    };
    let plan = match crate::progress::plan_stream_append(&stored, chunks, max_chunks) {
        crate::progress::StreamAppend::Ready(plan) => plan,
        crate::progress::StreamAppend::NeedsCount => {
            let count = stream_chunk_count(conn, exec_id).await?;
            crate::progress::plan_stream_append_counted(&stored, count, chunks, max_chunks)
        }
    };

    let mut inserted = 0usize;
    for batch in plan.insert.chunks(STREAM_CHUNK_INSERT_BATCH) {
        let rows: Vec<crate::models::NewHarvestStreamChunk<'_>> = batch
            .iter()
            .map(|c| crate::models::NewHarvestStreamChunk {
                workflow_exec_id: exec_id.as_uuid(),
                stream_offset: c.offset,
                chunk: &c.chunk,
            })
            .collect();
        inserted += diesel::insert_into(dsl::harvest_stream_chunks)
            .values(&rows)
            .on_conflict((dsl::workflow_exec_id, dsl::stream_offset))
            .do_nothing()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }

    if let Some(marker) = plan.marker {
        diesel::insert_into(dsl::harvest_stream_chunks)
            .values(crate::models::NewHarvestStreamChunk {
                workflow_exec_id: exec_id.as_uuid(),
                stream_offset: DURABLE_STREAM_TRUNCATION_OFFSET,
                chunk: &marker,
            })
            .on_conflict((dsl::workflow_exec_id, dsl::stream_offset))
            .do_nothing()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }

    Ok(inserted)
}

/// The count of stored chunks of a run, for the cap (issue #2083).
///
/// The caller holds the run's advisory lock and found no marker, so every
/// counted row is a real chunk. The read touches every stored chunk of the
/// run, so the planner asks for it only near the cap.
async fn stream_chunk_count(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<u64> {
    use crate::schema::harvest_stream_chunks::dsl;

    let stored: i64 = dsl::harvest_stream_chunks
        .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(u64::try_from(stored).unwrap_or(0))
}

/// Load up to `limit` durable stream chunks above `after`, in offset order.
///
/// `after` is exclusive. `None` reads from the first chunk.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the query fails.
pub async fn load_stream_chunks(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    after: Option<i64>,
    limit: i64,
) -> HarvestResult<Vec<crate::models::HarvestStreamChunk>> {
    use crate::schema::harvest_stream_chunks::dsl;

    let mut q = dsl::harvest_stream_chunks
        .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
        .into_boxed();
    if let Some(after) = after {
        q = q.filter(dsl::stream_offset.gt(after));
    }
    q.order(dsl::stream_offset.asc())
        .limit(limit)
        .select(crate::models::HarvestStreamChunk::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Delete every durable stream chunk of an execution (issue #1974 and #495).
///
/// The PII erasure path calls it. Chunk content is free-form author output,
/// so it can carry personal data. Returns the number of deleted rows.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the delete fails.
pub async fn delete_stream_chunks(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<usize> {
    use crate::schema::harvest_stream_chunks::dsl;

    diesel::delete(dsl::harvest_stream_chunks.filter(dsl::workflow_exec_id.eq(exec_id.as_uuid())))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Delete the agent cost ledger rows of `exec_id` (issue #2267).
///
/// The PII erasure path calls it. Returns the number of deleted rows.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the delete fails.
pub async fn delete_llm_ledger(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<usize> {
    use crate::schema::harvest_llm_ledger::dsl;

    diesel::delete(dsl::harvest_llm_ledger.filter(dsl::workflow_exec_id.eq(exec_id.as_uuid())))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Guarded exactly-once stamp for the operator early-warning soft threshold
/// on workflow history bloat (issue #704).
///
/// Called by the worker, post-commit (in autocommit), when a still-RUNNING
/// execution's recorded history event count has just crossed
/// `history_bloat_warn_fraction * event_hard_cap` for the first time.
///
/// The `WHERE history_bloat_warned_at IS NULL` guard makes this exactly-once
/// and race-safe. Concurrent workers can race to persist the next cycle of the
/// same execution. An already-warned execution can be re-dispatched. Neither
/// can double-stamp the row. Returns `Ok(true)` iff THIS call performed the
/// transition (the row was NULL and is now stamped). The caller then emits the
/// counter exactly once. `Ok(false)` means an earlier cycle or a racing worker
/// already stamped it, and the caller must not emit again.
pub async fn mark_history_bloat_warned(
    conn: &mut AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
) -> crate::error::HarvestResult<bool> {
    use crate::schema::harvest_workflow_executions::dsl;

    let rows = diesel::update(
        dsl::harvest_workflow_executions
            .find(exec_id.as_uuid())
            .filter(harvest_workflow_executions_ext::history_bloat_warned_at.is_null()),
    )
    .set(SetExt(
        harvest_workflow_executions_ext::history_bloat_warned_at.eq(diesel::dsl::now),
    ))
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(rows > 0)
}

/// The first line of `error`, cut to 240 characters, or `None` when blank.
///
/// A child row shows it as `error_summary`. The SQLite plugin calls it too
/// (issue #2468).
#[must_use]
pub fn summarize_error(error: Option<String>) -> Option<String> {
    const MAX_ERROR_SUMMARY_CHARS: usize = 240;

    let first_line = error?.lines().next()?.trim().to_string();
    if first_line.is_empty() {
        return None;
    }

    Some(first_line.chars().take(MAX_ERROR_SUMMARY_CHARS).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::WorkflowEvent;
    use crate::types::{ActivityExecId, ExecutionId};
    use jiff::Timestamp;

    /// A tree read bounds its relay rows with its fetch window. The read
    /// carries the window as a `LIMIT` bind, after a total order, so a
    /// large backlog costs one window and the cut is stable.
    #[test]
    fn the_pending_start_read_carries_its_window_as_a_limit() {
        let parents = vec![uuid::Uuid::nil()];
        let bounded = diesel::debug_query::<diesel::pg::Pg, _>(&pending_cross_shard_starts_query(
            parents.clone(),
            Some(4),
        ))
        .to_string();
        assert!(
            bounded.contains(
                r#"ORDER BY "harvest_cross_shard_children"."created_at" ASC, "harvest_cross_shard_children"."child_exec_id" ASC LIMIT $3"#
            ),
            "{bounded}"
        );
        assert!(bounded.ends_with("4]"), "the window is the bind: {bounded}");

        let unbounded = diesel::debug_query::<diesel::pg::Pg, _>(
            &pending_cross_shard_starts_query(parents, None),
        )
        .to_string();
        assert!(!unbounded.contains("LIMIT"), "{unbounded}");
    }

    /// A children page reads its relay rows newest first, past its cursor,
    /// with its name filter and its window as the limit.
    #[test]
    fn the_pending_start_page_read_carries_its_cursor_filter_and_window() {
        let parents = vec![uuid::Uuid::nil()];
        let page = PendingCrossShardStartPage {
            workflow_name: Some("child_wf".to_owned()),
            before: Some(WorkflowChildCursor {
                started_at: jiff::Timestamp::UNIX_EPOCH,
                exec_id: uuid::Uuid::max(),
            }),
            limit: 2,
        };
        let sql = diesel::debug_query::<diesel::pg::Pg, _>(&pending_cross_shard_starts_page_query(
            parents.clone(),
            &page,
        ))
        .to_string();
        assert!(
            sql.contains(
                r#"ORDER BY "harvest_cross_shard_children"."created_at" DESC, "harvest_cross_shard_children"."child_exec_id" DESC LIMIT $"#
            ),
            "{sql}"
        );
        assert!(
            sql.contains(r#""harvest_cross_shard_children"."workflow_name" = $"#),
            "{sql}"
        );
        assert!(
            sql.contains(r#"("harvest_cross_shard_children"."created_at" < $"#)
                && sql.contains(r#""harvest_cross_shard_children"."child_exec_id" < $"#),
            "{sql}"
        );
        assert!(sql.contains("\"child_wf\""), "the name is a bind: {sql}");
        assert!(sql.ends_with("2]"), "the window is the last bind: {sql}");

        let plain =
            diesel::debug_query::<diesel::pg::Pg, _>(&pending_cross_shard_starts_page_query(
                parents,
                &PendingCrossShardStartPage {
                    workflow_name: None,
                    before: None,
                    limit: 3,
                },
            ))
            .to_string();
        assert!(!plain.contains(r#""workflow_name" ="#), "{plain}");
        assert!(!plain.contains(r#""created_at" <"#), "{plain}");
        assert!(plain.contains("LIMIT $"), "{plain}");
    }

    #[test]
    fn stored_event_has_sequential_event_id() {
        let exec_id = ExecutionId::new();
        let events = vec![
            WorkflowEvent::WorkflowStarted {
                input: serde_json::json!({}),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id: ActivityExecId::new(),
                name: "send_email".into(),
                input: serde_json::Value::Null,
                queue: "default".into(),
                result_cap: None,
            },
        ];

        let rows = events_to_insert_rows(exec_id, &events).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].event_id, 0);
        assert_eq!(rows[1].event_id, 1);
        assert_eq!(rows[0].event_type, "WorkflowStarted");
        assert_eq!(rows[1].event_type, "ActivityScheduled");
    }

    /// An event id counts up from `start_id`, and an overflow is an error.
    #[test]
    fn event_id_at_counts_from_the_start_and_refuses_an_overflow() {
        assert_eq!(event_id_at(5, 0).unwrap(), 5);
        assert_eq!(event_id_at(5, 3).unwrap(), 8);
        assert_eq!(event_id_at(i32::MAX, 0).unwrap(), i32::MAX);
        assert!(event_id_at(i32::MAX, 1).is_err());
        assert!(event_id_at(0, usize::MAX).is_err());
    }

    /// The text rows carry the ids and types of the `Value` rows, and their
    /// text holds the same JSON (issue #2804).
    #[test]
    fn text_rows_match_the_value_rows() {
        let exec_id = ExecutionId::new();
        let events = vec![
            WorkflowEvent::WorkflowStarted {
                input: serde_json::json!({"a": [1, 2, {"b": null}]}),
                timestamp: jiff::Timestamp::UNIX_EPOCH,
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::WorkflowCompleted {
                output: serde_json::json!("done"),
            },
        ];
        let values = events_to_insert_rows_from(exec_id, &events, 7).unwrap();
        let texts = event_rows_from(exec_id, &events, 7, &DEFAULT_PAYLOAD_CODECS).unwrap();
        assert_eq!(values.len(), texts.len());
        for (value, text) in values.iter().zip(&texts) {
            assert_eq!(text.workflow_exec_id, value.workflow_exec_id);
            assert_eq!(text.event_id, value.event_id);
            assert_eq!(text.event_type, value.event_type);
            let EventJson::Text(bytes) = &text.event_data else {
                panic!("the append path binds text");
            };
            let parsed: serde_json::Value = serde_json::from_slice(bytes).unwrap();
            assert_eq!(parsed, value.event_data);
        }
    }

    /// Pins [`NEW_HARVEST_EVENT_COLUMNS`], and therefore
    /// [`ROWS_PER_EVENT_INSERT_CHUNK`], to `NewHarvestEvent`'s real field
    /// count, by exhaustive destructure (issue #1589, mirrors
    /// `queue.rs`'s identical regression test for `NewTaskQueueItem`).
    /// Adding, removing, or renaming a field breaks this match at compile
    /// time. The chunk size then cannot silently drift out of sync with the
    /// row width it bounds.
    #[cfg(feature = "db")]
    #[test]
    fn new_harvest_event_column_count_matches_the_constant() {
        let sample = NewHarvestEvent {
            workflow_exec_id: uuid::Uuid::nil(),
            event_id: 0,
            event_type: "WorkflowStarted",
            event_data: serde_json::Value::Null,
        };
        let NewHarvestEvent {
            workflow_exec_id: _,
            event_id: _,
            event_type: _,
            event_data: _,
        } = sample;
        // The append path inserts `EventInsertRow` (issue #2804). It must
        // bind the same columns, so the chunk bound holds for it too.
        let EventInsertRow {
            workflow_exec_id: _,
            event_id: _,
            event_type: _,
            event_data: _,
        } = EventInsertRow::from(NewHarvestEvent {
            workflow_exec_id: uuid::Uuid::nil(),
            event_id: 0,
            event_type: "WorkflowStarted",
            event_data: serde_json::Value::Null,
        });
        const {
            assert!(NEW_HARVEST_EVENT_COLUMNS == 4);
            assert!(
                ROWS_PER_EVENT_INSERT_CHUNK * NEW_HARVEST_EVENT_COLUMNS <= POSTGRES_MAX_BIND_PARAMS
            );
        }
    }

    /// Pins [`NEW_HARVEST_PAYLOAD_REF_COLUMNS`], and therefore
    /// [`ROWS_PER_PAYLOAD_REF_INSERT_CHUNK`], to `NewHarvestPayloadRef`'s
    /// real field count, by exhaustive destructure (issue #1589). Adding,
    /// removing, or renaming a field breaks this match at compile time.
    #[cfg(feature = "db")]
    #[test]
    fn new_harvest_payload_ref_column_count_matches_the_constant() {
        let sample = crate::models::NewHarvestPayloadRef {
            blob_key: String::new(),
            workflow_exec_id: uuid::Uuid::nil(),
            store_id: String::new(),
            byte_len: 0,
        };
        let crate::models::NewHarvestPayloadRef {
            blob_key: _,
            workflow_exec_id: _,
            store_id: _,
            byte_len: _,
        } = sample;
        const {
            assert!(NEW_HARVEST_PAYLOAD_REF_COLUMNS == 4);
            assert!(
                ROWS_PER_PAYLOAD_REF_INSERT_CHUNK * NEW_HARVEST_PAYLOAD_REF_COLUMNS
                    <= POSTGRES_MAX_BIND_PARAMS
            );
        }
    }

    /// Mirrors `queue.rs`'s `chunk_bounds_splits_near_max_size_inputs_into_many_small_chunks`
    /// (issue #1589). A run of near-max-size `WorkflowStarted` inputs must
    /// split into many small chunks under [`MAX_EVENT_CHUNK_PAYLOAD_BYTES`],
    /// not all land in one chunk sized only by
    /// [`ROWS_PER_EVENT_INSERT_CHUNK`].
    #[cfg(feature = "db")]
    #[test]
    fn event_chunk_bounds_splits_near_max_size_inputs_into_many_small_chunks() {
        let near_max_bytes =
            usize::try_from(crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES).unwrap();
        let events: Vec<(ExecutionId, WorkflowEvent)> = (0..200)
            .map(|_| {
                let payload = "x".repeat(near_max_bytes);
                (
                    ExecutionId::new(),
                    WorkflowEvent::WorkflowStarted {
                        input: serde_json::json!(payload),
                        timestamp: Timestamp::now(),
                        last_completion_result: None,
                        last_error: None,
                        scheduled_time: None,
                    },
                )
            })
            .collect();
        let bounds = compute_event_chunk_bounds(&events);

        assert!(
            bounds.len() > 10,
            "200 near-max-size events must split into many small chunks, got {} chunk(s)",
            bounds.len()
        );
        for &(start, end) in &bounds {
            let row_sizes: Vec<usize> = events[start..end]
                .iter()
                .map(|(_, event)| json_byte_len(event))
                .collect();
            let chunk_payload: usize = row_sizes.iter().sum();
            let largest_row = row_sizes.iter().copied().max().unwrap_or(0);
            assert!(
                chunk_payload <= MAX_EVENT_CHUNK_PAYLOAD_BYTES + largest_row,
                "chunk [{start}, {end}) carries {chunk_payload} bytes, over the \
                 {MAX_EVENT_CHUNK_PAYLOAD_BYTES}-byte budget by more than one row's allowance"
            );
        }
        let mut next_expected = 0;
        for &(start, end) in &bounds {
            assert_eq!(start, next_expected, "chunks must be contiguous, no gaps");
            assert!(end > start, "every chunk must carry at least one event");
            next_expected = end;
        }
        assert_eq!(
            next_expected,
            events.len(),
            "every event must fall into a chunk"
        );
    }

    /// Issue #1589: a `pub` helper must not silently fence
    /// only the first event's shard. `distinct_shards` must report every
    /// shard a batch represents, deduplicated, so the caller can fence
    /// each one.
    #[cfg(feature = "db")]
    #[test]
    fn distinct_shards_reports_every_shard_deduplicated() {
        let shard_a = crate::types::ShardId::new(0);
        let shard_b = crate::types::ShardId::new(1);
        let started = |shard: crate::types::ShardId| {
            (
                ExecutionId::new_for_shard(shard),
                WorkflowEvent::WorkflowStarted {
                    input: serde_json::json!({}),
                    timestamp: Timestamp::now(),
                    last_completion_result: None,
                    last_error: None,
                    scheduled_time: None,
                },
            )
        };
        let events = vec![started(shard_a), started(shard_b), started(shard_a)];

        assert_eq!(distinct_shards(&events), vec![shard_a, shard_b]);
    }

    #[test]
    fn events_to_rows_serializes_json() {
        let exec_id = ExecutionId::new();
        let events = vec![WorkflowEvent::WorkflowCompleted {
            output: serde_json::json!({"result": 42}),
        }];

        let rows = events_to_insert_rows(exec_id, &events).unwrap();
        let data = &rows[0].event_data;
        // serde tagged enum with (tag = "type", content = "data") wraps in "data"
        assert!(
            data.get("data").is_some(),
            "serde adjacently-tagged enum should wrap payload in 'data' key, got: {data}"
        );
    }

    #[test]
    fn events_to_rows_preserves_event_type_name() {
        let exec_id = ExecutionId::new();
        let events = vec![
            WorkflowEvent::workflow_failed("boom"),
            WorkflowEvent::TimerFired {
                timer_id: crate::types::TimerId::new("t1"),
            },
            WorkflowEvent::SignalReceived {
                signal_name: "approve".into(),
                payload: serde_json::json!(true),
            },
        ];

        let rows = events_to_insert_rows(exec_id, &events).unwrap();
        for (row, event) in rows.iter().zip(events.iter()) {
            assert_eq!(
                row.event_type,
                event.type_name(),
                "event_type column must match WorkflowEvent::type_name()"
            );
        }
    }

    #[test]
    fn events_to_rows_from_applies_start_offset() {
        let exec_id = ExecutionId::new();
        let events = vec![
            WorkflowEvent::ActivityCompleted {
                activity_id: ActivityExecId::new(),
                output: serde_json::json!("ok"),
            },
            WorkflowEvent::WorkflowCompleted {
                output: serde_json::json!(null),
            },
        ];

        let rows = events_to_insert_rows_from(exec_id, &events, 5).unwrap();
        assert_eq!(rows[0].event_id, 5);
        assert_eq!(rows[1].event_id, 6);
    }

    #[test]
    fn events_to_rows_sets_exec_id_on_every_row() {
        let exec_id = ExecutionId::new();
        let events = vec![
            WorkflowEvent::WorkflowStarted {
                input: serde_json::Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::WorkflowCompleted {
                output: serde_json::Value::Null,
            },
        ];

        let rows = events_to_insert_rows(exec_id, &events).unwrap();
        for row in &rows {
            assert_eq!(row.workflow_exec_id, exec_id.as_uuid());
        }
    }

    #[test]
    fn empty_events_produce_empty_rows() {
        let exec_id = ExecutionId::new();
        let rows = events_to_insert_rows(exec_id, &[]);
        assert!(rows.unwrap().is_empty());
    }

    #[test]
    fn history_from_rows_deserializes_events() -> Result<(), serde_json::Error> {
        let exec_id = ExecutionId::new();
        let events = vec![
            WorkflowEvent::WorkflowStarted {
                input: serde_json::json!({"user": "alice"}),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id: ActivityExecId::new(),
                name: "send_email".into(),
                input: serde_json::json!({"to": "bob@example.com"}),
                queue: "default".into(),
                result_cap: None,
            },
            WorkflowEvent::WorkflowCompleted {
                output: serde_json::json!({"status": "ok"}),
            },
        ];

        let rows = events_to_insert_rows(exec_id, &events).unwrap();
        assert_eq!(rows.len(), 3);

        let deserialized: Result<Vec<WorkflowEvent>, _> = rows
            .iter()
            .map(|row| serde_json::from_value(row.event_data.clone()))
            .collect();
        let deserialized = deserialized?;

        assert_eq!(deserialized.len(), 3);
        assert!(matches!(
            deserialized[0],
            WorkflowEvent::WorkflowStarted { .. }
        ));
        assert!(matches!(
            deserialized[1],
            WorkflowEvent::ActivityScheduled { .. }
        ));
        assert!(matches!(
            deserialized[2],
            WorkflowEvent::WorkflowCompleted { .. }
        ));

        if let WorkflowEvent::WorkflowStarted { ref input, .. } = deserialized[0] {
            assert_eq!(input, &serde_json::json!({"user": "alice"}));
        } else {
            panic!("expected WorkflowStarted");
        }

        if let WorkflowEvent::ActivityScheduled {
            ref name,
            ref queue,
            ..
        } = deserialized[1]
        {
            assert_eq!(name, "send_email");
            assert_eq!(queue, "default");
        } else {
            panic!("expected ActivityScheduled");
        }

        if let WorkflowEvent::WorkflowCompleted { ref output } = deserialized[2] {
            assert_eq!(output, &serde_json::json!({"status": "ok"}));
        } else {
            panic!("expected WorkflowCompleted");
        }
        Ok(())
    }

    #[test]
    fn json_contains_type_tag() {
        let exec_id = ExecutionId::new();
        let events = vec![WorkflowEvent::MarkerRecorded {
            name: "checkpoint".into(),
            details: serde_json::json!({"step": 3}),
        }];

        let rows = events_to_insert_rows(exec_id, &events).unwrap();
        let data = &rows[0].event_data;
        // The "type" key comes from serde(tag = "type", content = "data")
        assert_eq!(
            data.get("type").and_then(serde_json::Value::as_str),
            Some("MarkerRecorded"),
            "serialized JSON must include the serde 'type' tag"
        );
    }
}
