//! The dispatch probe and the due dispatch hints.

use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

/// What a dispatch reference's row looks like right now (issue #1312).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchProbe {
    /// The row's `state` column.
    pub state: String,
    /// The time the row becomes claimable.
    pub scheduled_at: Timestamp,
    /// True when a worker holds the row.
    pub has_worker: bool,
    /// True when a live sticky pin names another worker (issue #1798).
    ///
    /// Session rows never set it. A session pin is a hard pin that does not
    /// expire, so the reference must keep its normal backoff.
    pub pinned_elsewhere: bool,
    /// The activity name of an activity row (issue #1836). A reference to a
    /// type at its adaptive limit returns when a slot is likely free.
    pub activity_name: Option<String>,
}

impl DispatchProbe {
    /// True when the row can still become claimable.
    #[must_use]
    pub fn is_pending(&self) -> bool {
        self.state == "PENDING"
    }
}

/// Read the state of the row a dispatch reference names (issue #1312).
///
/// The worker calls this only when the by-id claim returned `None`, to choose
/// between releasing the reference with backoff and acking it.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn dispatch_probe(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
) -> HarvestResult<Option<DispatchProbe>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        scheduled_at: Timestamp,
        #[diesel(sql_type = diesel::sql_types::Bool)]
        has_worker: bool,
        #[diesel(sql_type = diesel::sql_types::Bool)]
        pinned_elsewhere: bool,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        activity_name: Option<String>,
    }

    let rows: Vec<Row> = diesel::sql_query(dispatch_probe_query())
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .cache_prepared()
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows.into_iter().next().map(|row| DispatchProbe {
        state: row.state,
        scheduled_at: row.scheduled_at,
        has_worker: row.has_worker,
        pinned_elsewhere: row.pinned_elsewhere,
        activity_name: row.activity_name,
    }))
}

/// SQL for [`dispatch_probe`]. A primary-key read of four values.
#[must_use]
pub const fn dispatch_probe_query() -> &'static str {
    "SELECT state, scheduled_at, worker_id IS NOT NULL AS has_worker, \
            COALESCE( \
                session_id IS NULL \
                AND sticky_worker_id <> $2 \
                AND sticky_until > NOW(), \
                FALSE \
            ) AS pinned_elsewhere, \
            activity_name \
     FROM harvest_task_queue \
     WHERE id = $1"
}

/// SQL for [`due_dispatch_hints`], one queue per call (issue #1312).
///
/// One queue per statement so `idx_harvest_tq_poll` — which leads on
/// `queue_name` and then carries `priority DESC, scheduled_at` — serves both
/// the filter and the ordering. A single `queue_name = ANY(...)` statement
/// would sort the union of every queue instead.
///
/// The queue-pause anti-join keeps the sweep off a held queue (issue #619). A
/// paused queue's rows stay `PENDING` and due, so without it every sweep would
/// republish the whole backlog of the outage. The claim then fails the pause
/// gate, and each reference cycles through the release backoff instead. The
/// anti-join is one probe per statement, not one per row, because the query
/// binds exactly one queue name.
///
/// `id` closes the order. Two rows can share a priority and a due time, so
/// without it the order is not total and a page boundary is ambiguous. The
/// keyset walk in [`due_dispatch_hints_after_query`] needs a total order to
/// name the position it stopped at.
#[must_use]
pub const fn due_dispatch_hints_query() -> &'static str {
    "SELECT id, queue_name, scheduled_at, priority, task_type \
     FROM harvest_task_queue \
     WHERE queue_name = $1 \
       AND state = 'PENDING' \
       AND scheduled_at <= NOW() \
       AND NOT EXISTS (SELECT 1 FROM harvest_queue_pauses qp WHERE qp.queue_name = $1) \
     ORDER BY priority DESC, scheduled_at ASC, id ASC \
     LIMIT $2"
}

/// SQL for [`due_dispatch_hints_page`] with a cursor (issue #1312).
///
/// Same shape as [`due_dispatch_hints_query`] plus one keyset predicate, and
/// the same bind order for `$1` and `$2`. The cursor binds to `$3` priority,
/// `$4` due time and `$5` id.
///
/// **Why the sweep must paginate.** The sweep cannot see most claim gates.
/// Build routing, an activity pause, a concurrency cap, a capability match and
/// a rate limit all live in the claim predicate, not in this statement. A page
/// of rows that every worker rejects therefore looks claimable to the sweep. A
/// sweep that always reads the top page republishes exactly those rows on every
/// pass, and no row below the page is ever referenced. Under dispatch the
/// worker runs no Postgres claim after an empty read, so such a row is never
/// claimed at all. The keyset walk carries the sweep past the page instead.
///
/// The predicate is written as a disjunction on `(priority, scheduled_at, id)`
/// rather than as a row comparison, because `priority` descends while the other
/// two ascend. It keeps `priority` and `scheduled_at` as plain range tests on
/// the leading columns of `idx_harvest_tq_poll`, so the index still serves the
/// walk.
#[must_use]
pub const fn due_dispatch_hints_after_query() -> &'static str {
    "SELECT id, queue_name, scheduled_at, priority, task_type \
     FROM harvest_task_queue \
     WHERE queue_name = $1 \
       AND state = 'PENDING' \
       AND scheduled_at <= NOW() \
       AND NOT EXISTS (SELECT 1 FROM harvest_queue_pauses qp WHERE qp.queue_name = $1) \
       AND (priority < $3 \
            OR (priority = $3 AND scheduled_at > $4) \
            OR (priority = $3 AND scheduled_at = $4 AND id > $5)) \
     ORDER BY priority DESC, scheduled_at ASC, id ASC \
     LIMIT $2"
}

/// A position in the reconcile sweep's walk over one queue.
///
/// The three fields are the sweep's sort key, in order. Together they name one
/// row, so the next page starts strictly below it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchCursor {
    /// Priority of the last row of the page.
    pub priority: i32,
    /// Due time of the last row of the page.
    pub scheduled_at: Timestamp,
    /// Identifier of the last row of the page.
    pub id: Uuid,
}

/// One page of the reconcile sweep over one queue.
#[derive(Debug, Clone, Default)]
pub struct DispatchHintPage {
    /// The hints this page carries, in sweep order.
    pub hints: Vec<crate::dispatch::DispatchHint>,
    /// The position of the last row, or `None` for an empty page.
    pub cursor: Option<DispatchCursor>,
}

/// One page of due `PENDING` rows for `queue`, as dispatch hints (issue #1312).
///
/// This is the reconcile sweep's read. It is the durability floor for the
/// channel. A channel restart, a lost reference, a dropped hint and a crash
/// between commit and publish all converge through it.
///
/// `limit` bounds the rows returned. `after` continues a walk from an earlier
/// page; `None` starts at the top of the queue. The returned cursor names the
/// last row of the page. See [`due_dispatch_hints_after_query`] for why the
/// sweep walks rather than re-reading the top page.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn due_dispatch_hints_page(
    conn: &mut AsyncPgConnection,
    queue: &str,
    limit: usize,
    after: Option<&DispatchCursor>,
) -> HarvestResult<DispatchHintPage> {
    let capped = i64::try_from(limit).unwrap_or(i64::MAX);
    let rows: Vec<PendingHintRow> = match after {
        None => {
            diesel::sql_query(due_dispatch_hints_query())
                .bind::<diesel::sql_types::Text, _>(queue)
                .bind::<diesel::sql_types::BigInt, _>(capped)
                .load(conn)
                .await
        }
        Some(cursor) => {
            diesel::sql_query(due_dispatch_hints_after_query())
                .bind::<diesel::sql_types::Text, _>(queue)
                .bind::<diesel::sql_types::BigInt, _>(capped)
                .bind::<diesel::sql_types::Integer, _>(cursor.priority)
                .bind::<diesel::sql_types::Timestamptz, _>(cursor.scheduled_at.to_diesel())
                .bind::<diesel::sql_types::Uuid, _>(cursor.id)
                .load(conn)
                .await
        }
    }
    .map_err(crate::error::database_error)?;

    let cursor = rows.last().map(PendingHintRow::to_cursor);
    Ok(DispatchHintPage {
        hints: rows.into_iter().map(PendingHintRow::into_hint).collect(),
        cursor,
    })
}

/// The first page of due `PENDING` rows for every queue in `queues`.
///
/// `limit` bounds the rows returned per queue. A caller that must reach rows
/// below the first page walks with [`due_dispatch_hints_page`] instead.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn due_dispatch_hints(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    limit: usize,
) -> HarvestResult<Vec<crate::dispatch::DispatchHint>> {
    let mut hints = Vec::new();
    for queue in queues {
        let page = due_dispatch_hints_page(conn, queue, limit, None).await?;
        hints.extend(page.hints);
    }
    Ok(hints)
}

/// The columns a dispatch hint carries, read back from a row.
#[derive(diesel::QueryableByName)]
pub(super) struct PendingHintRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub(super) queue_name: String,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    scheduled_at: Timestamp,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    priority: i32,
    #[diesel(sql_type = diesel::sql_types::Text)]
    task_type: String,
}

impl PendingHintRow {
    /// The sweep position of this row.
    const fn to_cursor(&self) -> DispatchCursor {
        DispatchCursor {
            priority: self.priority,
            scheduled_at: self.scheduled_at,
            id: self.id,
        }
    }

    /// The hint for this row, borrowing the row.
    pub(super) fn to_hint(&self) -> crate::dispatch::DispatchHint {
        crate::dispatch::DispatchHint {
            task_id: self.id,
            queue_name: self.queue_name.clone(),
            scheduled_at: self.scheduled_at,
            priority: self.priority,
            shard: None,
            kind: Some(crate::dispatch::DispatchKind::from(self.task_type.as_str())),
        }
    }

    /// The hint for this row, consuming the row.
    fn into_hint(self) -> crate::dispatch::DispatchHint {
        crate::dispatch::DispatchHint {
            task_id: self.id,
            queue_name: self.queue_name,
            scheduled_at: self.scheduled_at,
            priority: self.priority,
            // A multi-shard runtime routes by installed CHANNEL, not by this
            // field (issue #1429). Each shard gets its own per-shard channel
            // and key family. A reference published into it already carries
            // an unambiguous shard identity by construction. This
            // hint-level field stays unset; nothing reads it yet.
            shard: None,
            kind: Some(crate::dispatch::DispatchKind::from(self.task_type.as_str())),
        }
    }
}

/// SQL for [`record_pending_hints`]. Reads the hint columns for named rows.
#[must_use]
pub const fn pending_hint_rows_query() -> &'static str {
    concat!(
        "SELECT id, queue_name, scheduled_at, priority, task_type \
         FROM harvest_task_queue \
         WHERE id = ANY($1) AND ",
        crate::row_guard::row_guard_sql!("state = 'PENDING'")
    )
}

/// Record a dispatch hint for one row a write left `PENDING`.
///
/// The values are already in the caller's hand. With no channel, the call
/// costs one atomic load and one task-local read. With one, it costs one
/// buffer push.
pub fn record_pending_hint(
    task_id: Uuid,
    queue_name: &str,
    scheduled_at: Timestamp,
    priority: i32,
    kind: crate::dispatch::DispatchKind,
) {
    if !crate::dispatch::hints_wanted() {
        return;
    }
    crate::dispatch::record_hint(crate::dispatch::DispatchHint {
        task_id,
        queue_name: queue_name.to_string(),
        scheduled_at,
        priority,
        shard: None,
        kind: Some(kind),
    });
}

/// Record dispatch hints for rows a write left `PENDING`, by id.
///
/// For the writers that do not hold the queue name, due time and priority in
/// the first place. The read runs **only** when a channel is installed, so a
/// deployment without one issues no extra statement.
///
/// A failure is logged and dropped: a hint is a latency optimization and the
/// reconcile sweep republishes any row this misses.
///
/// The read runs in chunks of [`PENDING_HINT_READ_CHUNK`] ids. A queue resume
/// can thaw a backlog of any size, and one statement carrying every id would
/// build an array bound only by that backlog.
pub async fn record_pending_hints(conn: &mut AsyncPgConnection, ids: &[Uuid]) {
    if ids.is_empty() || !crate::dispatch::hints_wanted() {
        return;
    }
    for chunk in ids.chunks(PENDING_HINT_READ_CHUNK) {
        let rows: Result<Vec<PendingHintRow>, _> = diesel::sql_query(pending_hint_rows_query())
            .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(chunk)
            .cache_prepared()
            .load(conn)
            .await;
        match rows {
            Ok(rows) => {
                crate::dispatch::record_hints(
                    rows.into_iter().map(PendingHintRow::into_hint).collect(),
                );
            }
            Err(error) => {
                tracing::debug!(
                    error = %error,
                    count = chunk.len(),
                    "failed to read dispatch hint rows; the reconcile sweep republishes them"
                );
            }
        }
    }
}

/// Largest number of ids one [`record_pending_hints`] statement carries.
const PENDING_HINT_READ_CHUNK: usize = 1_000;
