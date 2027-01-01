//! The chunked multi-row enqueue.

use super::dispatch_hints::record_pending_hint;
use super::enqueue::EnqueueParams;
use super::enqueue::check_enqueue_fairness_key;
use super::enqueue::insert_task_rows;
use super::enqueue::notify_enqueued;
use super::enqueue::send_task_rows;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::models::NewTaskQueueItem;
use crate::telemetry::TraceContextCarrier;
use crate::time::sql::ToPgInterval;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use uuid::Uuid;

/// Postgres's hard ceiling on bound parameters in one statement (`u16::MAX`,
/// the wire-protocol parameter-count field's width).
pub(super) const POSTGRES_MAX_BIND_PARAMS: usize = 65_535;

/// Bind parameters one `NewTaskQueueItem` row contributes to the `INSERT`
/// [`enqueue_batch`] issues -- its field count.
///
/// `new_task_queue_item_column_count_matches_the_constant` below pins this
/// number by exhaustive field destructure. Adding or removing a
/// `NewTaskQueueItem` field breaks that test at compile time until this
/// constant is updated too, so it cannot silently drift.
pub(super) const NEW_TASK_QUEUE_ITEM_COLUMNS: usize = 30;

/// Largest row count one `enqueue_batch` `INSERT` may carry.
///
/// Floor division, so `ROWS_PER_INSERT_CHUNK * NEW_TASK_QUEUE_ITEM_COLUMNS`
/// never reaches [`POSTGRES_MAX_BIND_PARAMS`]. `ctx.execute_activity_fan_out_raw`
/// accepts an uncapped `Vec`. [`enqueue_batch`] must not assume its caller
/// already bounded the batch. A single unchunked multi-row `INSERT` hits
/// Postgres's parameter ceiling at only a few thousand rows for this
/// row's width.
///
/// This bounds parameter count only, not memory -- see
/// [`MAX_CHUNK_PAYLOAD_BYTES`] for the second, independent bound a chunk
/// must also respect.
pub(super) const ROWS_PER_INSERT_CHUNK: usize =
    POSTGRES_MAX_BIND_PARAMS / NEW_TASK_QUEUE_ITEM_COLUMNS;

/// Byte budget on one chunk's summed JSON payload size (`input` +
/// `retry_policy` + `required_capabilities` + `context_headers` +
/// resolved `trace_context`, the fields [`enqueue_batch`] clones per row).
///
/// [`ROWS_PER_INSERT_CHUNK`] alone does not bound memory. An activity
/// input may validly reach [`crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES`]
/// (2 MiB). A run of near-max-size inputs would otherwise let a single
/// chunk hold thousands of them at once.
///
/// Four times that ceiling is wide enough for two cases at once.
/// Ordinary small-payload fan-outs still fill a chunk to
/// [`ROWS_PER_INSERT_CHUNK`] rows and batch efficiently. A handful of
/// near-max-size inputs forces a much smaller chunk instead. A single row
/// over this budget still gets its own one-row chunk, since
/// [`enqueue_batch`] must insert it either way.
pub(super) const MAX_CHUNK_PAYLOAD_BYTES: usize = 8 * 1024 * 1024; // 4x DEFAULT_MAX_ACTIVITY_INPUT_BYTES

const _: () =
    assert!(MAX_CHUNK_PAYLOAD_BYTES as u64 == 4 * crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES);

/// Exact byte length `serde_json::to_vec(value)` would produce, computed
/// without allocating that `Vec`.
fn json_byte_len(value: &serde_json::Value) -> usize {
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

/// Summed byte size of the JSON fields [`enqueue_batch`] clones for one
/// row -- the same fields [`MAX_CHUNK_PAYLOAD_BYTES`] budgets. Measured
/// from `EnqueueParams`' own borrowed fields, so no clone is needed just
/// to decide a chunk boundary.
pub(super) fn enqueue_params_payload_bytes(p: &EnqueueParams) -> usize {
    let mut bytes = json_byte_len(&p.input);
    if let Some(v) = &p.retry_policy {
        bytes += json_byte_len(v);
    }
    if let Some(v) = &p.required_capabilities {
        bytes += json_byte_len(v);
    }
    if let Some(v) = &p.context_headers {
        bytes += json_byte_len(v);
    }
    if let Some(v) = p
        .trace_context
        .as_ref()
        .and_then(TraceContextCarrier::to_json)
    {
        bytes += json_byte_len(&v);
    }
    bytes
}

/// Splits `params` into `[start, end)` index ranges, each within both
/// [`ROWS_PER_INSERT_CHUNK`] rows and [`MAX_CHUNK_PAYLOAD_BYTES`] of
/// summed JSON payload. Whichever bound is reached first ends a chunk.
///
/// Pure and synchronous: no I/O, no clone, only [`EnqueueParams`]'
/// borrowed fields. This is what makes chunk sizing directly unit
/// testable, and is the exact boundary logic [`enqueue_batch`] then acts
/// on. An empty `params` returns an empty `Vec`. A non-empty one always
/// returns at least one range, and every row falls into exactly one of
/// them, in order.
pub(super) fn compute_chunk_bounds(params: &[EnqueueParams]) -> Vec<(usize, usize)> {
    let mut chunk_bounds = Vec::new();
    let mut chunk_start = 0_usize;
    while chunk_start < params.len() {
        let mut chunk_end = chunk_start + 1;
        let mut payload_bytes = enqueue_params_payload_bytes(&params[chunk_start]);
        while chunk_end < params.len() && chunk_end - chunk_start < ROWS_PER_INSERT_CHUNK {
            let next_bytes = enqueue_params_payload_bytes(&params[chunk_end]);
            if payload_bytes + next_bytes > MAX_CHUNK_PAYLOAD_BYTES {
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

/// Insert several new tasks in one or more round trips and return their
/// ids, in the same order as `params`.
///
/// A workflow decision can fan out to `N` parallel activities in one
/// suspension, for example via `ctx.execute_activity_fan_out_raw`.
/// Persisting that decision used to call [`enqueue()`] once per activity,
/// issuing `N` single-row `INSERT`s in a `for` loop
/// (`persist_scheduled_activities`, Ledger perf pass). This function
/// inserts every row with one multi-row `INSERT` per chunk instead,
/// using the exact column set [`enqueue()`] writes.
///
/// # Chunking and peak memory
///
/// A chunk holds at most [`ROWS_PER_INSERT_CHUNK`] rows, the parameter
/// ceiling. It also holds at most [`MAX_CHUNK_PAYLOAD_BYTES`] of summed
/// JSON payload, the memory ceiling. Whichever bound is reached first
/// ends the chunk. Every chunk still carries at least one row, even one
/// whose own payload alone exceeds the byte budget.
///
/// Chunk boundaries are decided from `params`' own borrowed fields via
/// [`enqueue_params_payload_bytes`], with no clone. Each chunk then
/// builds its own small `Vec<NewTaskQueueItem>` -- the actual clones --
/// inserts it, and drops it before the next chunk is built. Peak extra
/// memory beyond what `params` itself already holds therefore stays
/// bounded by [`MAX_CHUNK_PAYLOAD_BYTES`], not by the whole batch's
/// payload total. A batch under one chunk still costs exactly one
/// `INSERT`. The common fan-out width pays none of this chunking's
/// overhead.
///
/// # Sticky pin (rare)
///
/// [`EnqueueParams::sticky_worker_id`] is only set for worker-session-pinned
/// activities (issue #606). An ordinary fan-out carries none of it. Every
/// row is inserted with `sticky_worker_id`/`sticky_until`/`sticky_timeout`
/// `NULL` first, exactly like [`enqueue()`]. A follow-up `UPDATE` then sets
/// those three columns for only the rows that asked for a pin, using the
/// database's own `NOW()`. This keeps the dominant statement, the insert,
/// at one call per chunk, regardless of chunk size. The rare per-row pin
/// `UPDATE` still costs `O(pinned rows)`, the same count [`enqueue()`]
/// itself would issue.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Config`] for an invalid
/// [`EnqueueParams::fairness_key`] or an out-of-range sticky timeout before
/// inserting any rows. Returns
/// [`crate::error::HarvestError::Database`] on insert failure.
pub async fn enqueue_batch(
    conn: &mut AsyncPgConnection,
    params: &[EnqueueParams],
) -> HarvestResult<Vec<Uuid>> {
    if params.is_empty() {
        return Ok(Vec::new());
    }
    for p in params {
        check_enqueue_fairness_key(p)?;
    }

    let task_ids: Vec<Uuid> = params.iter().map(|_| Uuid::new_v4()).collect();

    // Autocommit can persist a chunk before a later pin fails validation.
    let mut pins = Vec::new();
    for (p, &task_id) in params.iter().zip(&task_ids) {
        if let (Some(worker_id), Some(timeout)) = (p.sticky_worker_id.as_deref(), p.sticky_timeout)
        {
            let chrono_timeout = super::StickyHint::new(worker_id, timeout).chrono_timeout()?;
            pins.push((task_id, worker_id, chrono_timeout));
        }
    }

    // A chunk returns a stamp only inside the caller's transaction. All chunks
    // share that transaction, so the first stamp serves every note.
    let mut stamp = None;
    // Byte-and-row-bounded chunk boundaries, decided up front from
    // `params`' borrowed fields -- see `compute_chunk_bounds`'s doc
    // comment. No row is cloned until its chunk is actually built below.
    for (start, end) in compute_chunk_bounds(params) {
        let param_chunk = &params[start..end];
        let id_chunk = &task_ids[start..end];

        let rows = task_rows(param_chunk, id_chunk);
        let chunk_stamp = insert_task_rows(conn, &rows).await?;
        stamp = stamp.or(chunk_stamp);
    }

    // Sticky pin follow-up (rare -- see the doc comment above). Same shape as
    // enqueue()'s own follow-up UPDATE, run once per row that asked for one.
    for (task_id, worker_id, chrono_timeout) in pins {
        diesel::sql_query(
            "UPDATE harvest_task_queue \
             SET sticky_worker_id = $2, \
                 sticky_until = NOW() + $3, \
                 sticky_timeout = $3 \
             WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .bind::<diesel::sql_types::Interval, _>(chrono_timeout.to_pg_interval())
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    }

    announce_tasks(conn, params, &task_ids, stamp).await?;
    Ok(task_ids)
}

/// The insert rows of `params`, one per id. The sticky columns stay `NULL`.
fn task_rows<'a>(params: &'a [EnqueueParams], task_ids: &[Uuid]) -> Vec<NewTaskQueueItem<'a>> {
    params
        .iter()
        .zip(task_ids)
        .map(|(p, &task_id)| {
            let concurrency_cap = p
                .max_concurrent
                .map(|n| i32::try_from(n).unwrap_or(i32::MAX));
            NewTaskQueueItem {
                id: task_id,
                queue_name: &p.queue_name,
                task_type: p.task_type.as_str(),
                workflow_exec_id: p.workflow_exec_id,
                activity_name: p.activity_name.as_deref(),
                activity_id: p.activity_id,
                input: p.input.clone(),
                priority: p.priority,
                max_attempts: p.max_attempts,
                scheduled_at: p.scheduled_at,
                heartbeat_timeout: p.heartbeat_timeout,
                start_to_close: p.start_to_close,
                schedule_to_start: p.schedule_to_start,
                retry_policy: p.retry_policy.clone(),
                heartbeat_details: None,
                sticky_worker_id: None,
                sticky_until: None,
                sticky_timeout: None,
                trace_context: p
                    .trace_context
                    .as_ref()
                    .and_then(TraceContextCarrier::to_json),
                concurrency_key: p.concurrency_key.as_deref(),
                concurrency_cap,
                required_build_id: p.required_build_id.as_deref(),
                rate_limit_key: p.rate_limit_key.as_deref(),
                schedule_to_close_at: p.schedule_to_close_at,
                required_capabilities: p.required_capabilities.clone(),
                context_headers: p.context_headers.clone(),
                session_id: p.session_id,
                new_start: p.new_start,
                fairness_key: p.fairness_key.as_deref(),
                decision_partition: p
                    .decision_partition
                    .map(crate::decision_owner::DecisionPartition::as_i16),
            }
        })
        .collect()
}

/// Stage the wakes of new tasks, then record their dispatch hints.
async fn announce_tasks(
    conn: &mut AsyncPgConnection,
    params: &[EnqueueParams],
    task_ids: &[Uuid],
    stamp: Option<crate::notify::Stamp>,
) -> HarvestResult<()> {
    for (p, &task_id) in params.iter().zip(task_ids) {
        notify_enqueued(conn, stamp.clone(), p, task_id).await?;
    }
    for (p, &task_id) in params.iter().zip(task_ids) {
        record_pending_hint(
            task_id,
            &p.queue_name,
            p.scheduled_at,
            p.priority,
            crate::dispatch::DispatchKind::from(p.task_type.as_str()),
        );
    }
    Ok(())
}

/// An [`enqueue_batch`] that is checked and ready for a pipeline.
///
/// [`send`](Self::send) goes in a pipeline. [`announce`](Self::announce)
/// follows once every reply of the pipeline is good.
pub struct PreparedBatch<'a> {
    params: &'a [EnqueueParams],
    task_ids: Vec<Uuid>,
    rows: Vec<NewTaskQueueItem<'a>>,
    /// The insert returns the stamp of its transaction.
    stamped: bool,
    /// The first rows of the batch that this worker starts at once.
    started: Option<(usize, &'a str)>,
}

/// The replies of [`PreparedBatch::send`].
pub struct SentBatch {
    stamp: Option<crate::notify::Stamp>,
    /// The rows that the insert wrote as started.
    pub(crate) started: Vec<crate::models::TaskQueueItem>,
}

impl<'a> PreparedBatch<'a> {
    /// Check `params` and build the rows of one insert.
    ///
    /// Returns `None` for a batch that is empty, that needs more than one
    /// chunk, or that has a row with a sticky pin.
    ///
    /// Call it inside the transaction that the batch belongs to.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::HarvestError::Config`] for an invalid
    /// [`EnqueueParams::fairness_key`].
    pub(crate) fn new(
        conn: &mut AsyncPgConnection,
        params: &'a [EnqueueParams],
    ) -> HarvestResult<Option<Self>> {
        if params.iter().any(|p| p.sticky_worker_id.is_some())
            || compute_chunk_bounds(params).len() != 1
        {
            return Ok(None);
        }
        for p in params {
            check_enqueue_fairness_key(p)?;
        }
        let task_ids: Vec<Uuid> = params.iter().map(|_| Uuid::new_v4()).collect();
        Ok(Some(Self {
            params,
            rows: task_rows(params, &task_ids),
            task_ids,
            stamped: crate::notify::stamp_wanted(conn),
            started: None,
        }))
    }

    /// Write the first `rows` rows as claimed and started by `worker_id`.
    ///
    /// See [`crate::eager_start`]. Such a row needs no wake and no hint.
    pub(crate) const fn starting(mut self, rows: usize, worker_id: &'a str) -> Self {
        self.started = Some((rows, worker_id));
        self
    }

    /// The number of rows that the batch writes as started.
    fn started_rows(&self) -> usize {
        self.started
            .map_or(0, |(rows, _)| rows.min(self.rows.len()))
    }

    /// The number of rows that wait for a claim.
    pub(crate) fn queued_rows(&self) -> usize {
        self.rows.len() - self.started_rows()
    }

    /// Insert the rows. It stages no wake and records no hint.
    ///
    /// A small batch goes as one insert for each row, in row order. The
    /// connection caches the text of a single row only, for the reason in
    /// [`send_task_rows`]. An insert of several rows is prepared each time, and
    /// that costs one round trip. In a pipeline the single rows cost none.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::HarvestError::Database`] on insert failure.
    pub(crate) async fn send(&self, shared: &AsyncPgConnection) -> HarvestResult<SentBatch> {
        let (started, queued) = self.rows.split_at(self.started_rows());
        let worker_id = self.started.map_or("", |(_, worker_id)| worker_id);
        let started = futures::future::join_all(
            started
                .iter()
                .map(|row| super::eager::send_started_row(shared, row, worker_id)),
        );
        let queued = async {
            if queued.len() > crate::cached_stmt::CACHED_BATCH_ROWS {
                return send_task_rows(shared, queued, self.stamped).await;
            }
            let singles = queued
                .chunks(1)
                .map(|row| send_task_rows(shared, row, self.stamped));
            // All rows are in one transaction, so each stamp is the same.
            let stamps: HarvestResult<Vec<_>> = futures::future::join_all(singles)
                .await
                .into_iter()
                .collect();
            Ok(stamps?.into_iter().flatten().next())
        };
        // Every reply arrives before the first error is returned.
        let (started, stamp) = futures::future::join(started, queued).await;
        Ok(SentBatch {
            started: started.into_iter().collect::<HarvestResult<_>>()?,
            stamp: stamp?,
        })
    }

    /// Stage the wakes and record the hints of the rows that wait for a claim.
    /// Returns the rows that the insert wrote as started.
    ///
    /// # Errors
    ///
    /// Returns a database error when the stage call fails.
    pub(crate) async fn announce(
        self,
        conn: &mut AsyncPgConnection,
        sent: SentBatch,
    ) -> HarvestResult<Vec<crate::models::TaskQueueItem>> {
        let first = self.started_rows();
        let (params, task_ids) = (&self.params[first..], &self.task_ids[first..]);
        announce_tasks(conn, params, task_ids, sent.stamp).await?;
        Ok(sent.started)
    }
}
