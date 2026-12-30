//! The check for unfinished signal and update handlers.

use diesel_async::AsyncPgConnection;

use crate::error::HarvestResult;
use crate::store;
use crate::types::ExecutionId;

/// Scans workflow history for unresolved update handlers and records warning logs/metrics if any exist.
pub async fn check_and_report_unfinished_handlers(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    workflow_name: &str,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<()> {
    // Counting unfinished updates needs only event variants and update IDs, not payloads.
    let history = store::load_history_undecoded(conn, exec_id).await?;
    crate::telemetry::report_unfinished_update_handlers(
        metrics,
        exec_id,
        workflow_name,
        history.events,
    );
    Ok(())
}

/// Executions checked per [`check_and_report_unfinished_handlers_batch`]
/// round trip.
///
/// Review findings on PR #1739, in two passes.
///
/// The first pass flagged an unchunked [`store::load_histories_undecoded_batch`]
/// call. It materializes every requested history into one map before this
/// function reads any of them. A parent-close cascade is bounded only by
/// its own fan-out width. An unbounded `checks` list therefore makes peak
/// memory proportional to the sum of every history in the cascade.
///
/// Chunking the *loader's own* `exec_ids` fixed that call's shape. The second
/// pass found the regression survived one layer up. This function's own
/// accumulator still held every chunk's decoded histories for the life of
/// the whole call, so peak memory was unchanged.
///
/// The fix lives here, not in the loader. This function chunks `checks`
/// itself, calls the loader once per chunk, and finishes reporting that
/// chunk before moving to the next. The loader's own returned map, and
/// every history inside it, is dropped at the end of each loop iteration.
/// Peak memory is therefore bounded by one chunk's histories at a time,
/// not by the whole batch.
const UNFINISHED_HANDLER_CHECK_CHUNK: usize = 100;

/// One run whose unfinished update handlers a caller reports after its
/// transaction commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredCheck {
    /// The run.
    pub exec_id: ExecutionId,
    /// The workflow type of the run.
    pub workflow_name: String,
    /// The terminal counter that the report records for a child that a
    /// parent-close cascade closed. `None` for any other run: its caller
    /// records its terminal itself.
    pub cascade_terminal: Option<CascadeTerminal>,
}

/// The terminal counter of a child that a parent-close cascade closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CascadeTerminal {
    /// The queue of the child, the `queue` label of the counter.
    pub queue_name: String,
    /// `Cancelled` for a `RequestCancel` policy, `Terminated` for a
    /// `Terminate` policy. The cross-shard cascade records the same.
    pub status: crate::telemetry::WorkflowStatus,
}

impl DeferredCheck {
    /// A check with no terminal counter.
    #[must_use]
    pub const fn new(exec_id: ExecutionId, workflow_name: String) -> Self {
        Self {
            exec_id,
            workflow_name,
            cascade_terminal: None,
        }
    }

    /// A check for a child that a parent-close cascade closed.
    #[must_use]
    pub fn cascade_closed(
        exec_id: ExecutionId,
        workflow_name: &str,
        queue_name: &str,
        status: crate::telemetry::WorkflowStatus,
    ) -> Self {
        Self {
            exec_id,
            workflow_name: workflow_name.to_string(),
            cascade_terminal: Some(CascadeTerminal {
                queue_name: queue_name.to_string(),
                status,
            }),
        }
    }
}

impl DeferredCheck {
    /// Record the terminal counter of a cascade-closed child. Does nothing
    /// for any other check. Call it only after the cascade commits.
    pub fn emit_cascade_terminal(
        &self,
        metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    ) {
        if let (Some(metrics), Some(terminal)) = (metrics, &self.cascade_terminal) {
            crate::telemetry::emit_workflow_terminal(
                metrics,
                &self.workflow_name,
                &terminal.queue_name,
                terminal.status,
            );
        }
    }

    /// Record the cascade terminal of this check, then report its unfinished
    /// update handlers. Call it only after the caller's transaction commits.
    ///
    /// # Errors
    ///
    /// Returns the error of [`check_and_report_unfinished_handlers`]. The
    /// terminal counter is recorded first, so an error does not drop it.
    pub async fn report(
        &self,
        conn: &mut AsyncPgConnection,
        metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    ) -> HarvestResult<()> {
        self.emit_cascade_terminal(metrics);
        check_and_report_unfinished_handlers(conn, self.exec_id, &self.workflow_name, metrics).await
    }
}

impl From<(ExecutionId, String)> for DeferredCheck {
    fn from((exec_id, workflow_name): (ExecutionId, String)) -> Self {
        Self::new(exec_id, workflow_name)
    }
}

/// Record the terminal counter of each cascade-closed child in `checks`.
fn emit_cascade_terminals(
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    checks: &[DeferredCheck],
) {
    for check in checks {
        check.emit_cascade_terminal(metrics);
    }
}

/// Batched form of [`check_and_report_unfinished_handlers`] for many
/// executions closed in the same operation.
///
/// Covers a parent-close cascade, a superseded-run cancellation, or any
/// other post-commit cleanup that collects more than one `(exec_id,
/// workflow_name)` pair before reporting.
///
/// Every call site this replaces looped over its own collected pairs. Each
/// issued one `check_and_report_unfinished_handlers` call, one
/// `harvest_events` query per pair, and discarded each call's error
/// independently (`let _ = ...`). This does the same job with one
/// `harvest_events` query per [`UNFINISHED_HANDLER_CHECK_CHUNK`]-sized
/// chunk of `checks` ([`store::load_histories_undecoded_batch`]). It
/// reports each chunk from its own in-memory result before moving on.
///
/// # Error-isolation trade-off
///
/// The old per-pair loop kept one pair's failure from affecting any other:
/// each ran its own independent query. Chunked, a single query failure is
/// reported for its own chunk and every later chunk too. The error
/// propagates out of this function entirely, so no later chunk is ever
/// attempted. That failure is a connection error, or one row's
/// `event_data` failing to deserialize. Every caller already discards this
/// error (`let _ = ...`) exactly as it did before chunking.
///
/// A connection failure would already have failed every pair's own query
/// too, in the old loop. Only an undecodable `event_data` value is a real
/// behavior change. Previously it dropped just that one pair's report; now
/// it drops its whole chunk's and every later chunk's. This function
/// reports on already-committed workflow history, which never disagreed
/// with this shape before commit. The fixture and integration suite that
/// exercise this path would already fail if it ever did.
///
/// # Cascade terminals
///
/// A check that a parent-close cascade made carries the terminal of its
/// child. This function records each such terminal counter first, before
/// any query, so a query failure does not drop it. Each caller calls this
/// function once, after its transaction commits. A rollback then records
/// nothing.
pub async fn check_and_report_unfinished_handlers_batch(
    conn: &mut AsyncPgConnection,
    checks: &[DeferredCheck],
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<()> {
    emit_cascade_terminals(metrics, checks);
    for chunk in checks.chunks(UNFINISHED_HANDLER_CHECK_CHUNK) {
        let exec_ids: Vec<ExecutionId> = chunk.iter().map(|check| check.exec_id).collect();
        let mut histories = store::load_histories_undecoded_batch(conn, &exec_ids).await?;

        for DeferredCheck {
            exec_id,
            workflow_name,
            ..
        } in chunk
        {
            // `remove`, not `get` + `.clone()` (review finding on PR #1739).
            // Each `exec_id` is looked up at most once per
            // chunk. Taking ownership here avoids a full deep copy of the
            // decoded event vector, and its JSON payloads, per execution.
            // `HistoryMatcher::new` only needs that vector by value.
            let Some(history) = histories.remove(exec_id) else {
                continue;
            };
            crate::telemetry::report_unfinished_update_handlers(
                metrics,
                *exec_id,
                workflow_name,
                history.events,
            );
        }
        // `histories`, and every decoded `EventHistory` inside it, drops
        // here -- before the next chunk's query loads the next batch.
    }
    Ok(())
}
