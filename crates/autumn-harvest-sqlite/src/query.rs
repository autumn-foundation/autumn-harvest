//! Read-only workflow queries (issue #2022).
//!
//! A query replays the stored history to the run's frontier, then calls a
//! handler that `ctx.register_query` registered. It reads rows and writes
//! nothing. The replay driver and the terminal-run classifier come from the
//! core. A running run answers as the in-process Postgres query does. A
//! terminal run answers as the Postgres HTTP query does.

use std::collections::HashMap;
use std::time::Duration;

use autumn_harvest::context::{SharedState, WorkflowContext};
use autumn_harvest::error::NonDeterministicDetails;
use autumn_harvest::executor::{
    QueryReplayOutcome, TerminalQueryDecision, classify_terminal_query, drive_query_replay_async,
    history_reached_terminal_seal,
};
use autumn_harvest::frame::boxed;
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::telemetry::{MetricsRecorder, emit_query_completed};
use autumn_harvest::{
    ExecutionId, HarvestError, QueryHandlerInfo, WorkflowCommand, WorkflowEvent, WorkflowHandlerFn,
    WorkflowHistoryPolicy,
};
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::store;

/// The default query timeout. It matches the Postgres builder default.
pub const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(5);

/// The rows that a replay of one run reads (issue #2468).
///
/// It owns them, so a replay future borrows no connection. A query replay
/// and the awaitables report both build their context from it. The context
/// then matches the drive's context.
pub struct ReplayInput {
    exec: ExecutionId,
    history: Vec<WorkflowEvent>,
    input: Value,
    workflow_name: String,
    workflow_id: String,
    terminal: bool,
    pending_cancel: Option<String>,
    parent: Option<ExecutionId>,
    /// The drive's timeout and deadline, so `ctx.deadline()` matches (issue
    /// #2029).
    deadline: (Option<jiff::SignedDuration>, Option<jiff::Timestamp>),
    /// The ambient context headers of the run. `None` = the run has none.
    context_headers: Option<HashMap<String, String>>,
    /// The stored header cell of a stored load. A codec envelope stays an
    /// envelope. `None` for a decoded load.
    stored_headers: Option<Value>,
    /// The queue of the run, so `ctx.queue_name()` matches the drive.
    queue_name: String,
}

impl ReplayInput {
    /// Read the rows of `exec`, decoded under the default payload codecs.
    ///
    /// The connection needs no codec function, so an embedder can open its
    /// own. The Postgres `load_history` uses the same default codecs.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// a persistence error if a row cannot be read or decoded.
    pub fn load(conn: &Connection, exec: ExecutionId) -> SqliteResult<Self> {
        Self::load_with_codecs(conn, exec, &PayloadCodecs::default())
    }

    /// Read the rows of `exec`, decoded under `codecs`.
    ///
    /// # Errors
    ///
    /// As [`load`](Self::load).
    pub fn load_with_codecs(
        conn: &Connection,
        exec: ExecutionId,
        codecs: &PayloadCodecs,
    ) -> SqliteResult<Self> {
        Self::load_with(
            conn,
            exec,
            |conn, exec| store::load_history_with_codecs(conn, exec, codecs),
            |conn, exec| {
                crate::codec::decode_stored_column(
                    codecs,
                    &store::stored_execution_input(conn, exec)?,
                )
            },
            |conn, exec| {
                let headers = store::stored_context_headers(conn, exec)?
                    .map(|cell| {
                        crate::codec::decode_stored_column(codecs, &cell.to_string())
                            .and_then(|plain| Ok(serde_json::from_value(plain)?))
                    })
                    .transpose()?;
                Ok((headers, None))
            },
        )
    }

    /// Read the rows of `exec`, decoded by the codec function of `conn`.
    ///
    /// A runtime and a reader put their codecs on their own connection.
    pub(crate) fn load_installed(conn: &Connection, exec: ExecutionId) -> SqliteResult<Self> {
        Self::load_with(
            conn,
            exec,
            store::load_history,
            store::execution_input,
            |conn, exec| Ok((store::context_headers(conn, exec)?, None)),
        )
    }

    /// Read the rows of `exec`, with the history as the store holds it.
    ///
    /// A codec envelope stays an envelope. A history export reads this
    /// form, so it decodes a payload only under its own gate.
    ///
    /// # Errors
    ///
    /// As [`load`](Self::load).
    pub fn load_stored(conn: &Connection, exec: ExecutionId) -> SqliteResult<Self> {
        Self::load_with(
            conn,
            exec,
            |conn, exec| {
                Ok(crate::operator::timed_history(conn, exec)?
                    .into_iter()
                    .map(|timed| timed.event)
                    .collect())
            },
            |conn, exec| {
                Ok(serde_json::from_str(&store::stored_execution_input(
                    conn, exec,
                )?)?)
            },
            |conn, exec| {
                let stored = store::stored_context_headers(conn, exec)?;
                Ok((store::clear_headers(stored.as_ref()), stored))
            },
        )
    }

    /// Read the rows of `exec`, with the history that `history` reads, the
    /// input that `input` reads and the headers that `headers` reads. The
    /// three read the same form, so a stored history goes with a stored
    /// input and a stored header cell.
    fn load_with(
        conn: &Connection,
        exec: ExecutionId,
        history: impl FnOnce(&Connection, ExecutionId) -> SqliteResult<Vec<WorkflowEvent>>,
        input: impl FnOnce(&Connection, ExecutionId) -> SqliteResult<Value>,
        headers: impl FnOnce(&Connection, ExecutionId) -> SqliteResult<StoredHeaders>,
    ) -> SqliteResult<Self> {
        // The state read goes first. It is the read that rejects an unknown id.
        let state = store::execution_state(conn, exec)?;
        let terminal = autumn_harvest::erase::is_terminal_state(&state);
        // A cancel request is pending only while the run is live (issue
        // #2021). The next drive sees it, so the replay sees it too.
        let pending_cancel = if terminal {
            None
        } else {
            store::cancel_request(conn, exec)?.map(|(reason, _)| reason)
        };
        let config = store::run_config(conn, exec)?;
        let (context_headers, stored_headers) = headers(conn, exec)?;
        Ok(Self {
            exec,
            history: history(conn, exec)?,
            input: input(conn, exec)?,
            workflow_name: store::workflow_name_of(conn, exec)?,
            workflow_id: store::workflow_id_of(conn, exec)?,
            terminal,
            pending_cancel,
            // A child sees its parent here, as on a drive (issue #2026).
            parent: store::parent_link(conn, exec)?.map(|(parent, _)| parent),
            deadline: config.context_deadline(),
            queue_name: config.queue().to_owned(),
            // The drive gives the stored headers to its context, so the
            // replay sees them too.
            context_headers,
            stored_headers,
        })
    }

    /// The workflow name of the run.
    #[must_use]
    pub fn workflow_name(&self) -> &str {
        &self.workflow_name
    }

    /// The business workflow id of the run.
    #[must_use]
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    /// Whether the run is in a terminal state.
    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        self.terminal
    }

    /// The stored history of the run.
    #[must_use]
    pub fn history(&self) -> &[WorkflowEvent] {
        &self.history
    }

    /// The stored history of the run, owned.
    #[must_use]
    pub fn into_history(self) -> Vec<WorkflowEvent> {
        self.history
    }

    /// The parent run, for a child run.
    #[must_use]
    pub const fn parent(&self) -> Option<ExecutionId> {
        self.parent
    }

    /// The ambient context headers of the run, as the drive gives them to
    /// the workflow context. `None` = the run has none.
    #[must_use]
    pub const fn context_headers(&self) -> Option<&HashMap<String, String>> {
        self.context_headers.as_ref()
    }

    /// The stored header cell of a stored load, as the file holds it. A
    /// codec envelope stays an envelope, so an export decodes it only under
    /// its own gate. `None` for a decoded load or a run with no headers.
    #[must_use]
    pub const fn stored_context_headers(&self) -> Option<&Value> {
        self.stored_headers.as_ref()
    }

    /// The queue of the run, as the drive gives it to the workflow context.
    #[must_use]
    pub fn queue_name(&self) -> &str {
        &self.queue_name
    }

    /// The declared execution timeout and the deadline of the run.
    #[must_use]
    pub const fn deadline(&self) -> (Option<jiff::SignedDuration>, Option<jiff::Timestamp>) {
        self.deadline
    }

    /// A replay context and the run input.
    ///
    /// The drive builds its context with the same name, id, parent, history
    /// policy, pending cancel, deadline, context headers and queue. A handler that
    /// reads them then replays the same path.
    #[must_use]
    pub fn into_context(
        self,
        shared_state: SharedState,
        history_policy: WorkflowHistoryPolicy,
    ) -> (WorkflowContext, Value) {
        let ctx = WorkflowContext::for_replay_with_state_and_history_policy(
            self.exec,
            self.history,
            shared_state,
            history_policy,
        )
        .with_workflow_name(self.workflow_name)
        .with_workflow_id(self.workflow_id)
        .with_parent_execution_id(self.parent)
        .with_pending_cancellation(self.pending_cancel)
        .with_execution_timeout(self.deadline.0)
        .with_deadline(self.deadline.1)
        .with_context_headers(self.context_headers.unwrap_or_default())
        .with_queue_name(self.queue_name);
        (ctx, self.input)
    }
}

/// The decoded headers of a load, and the stored cell of a stored load.
type StoredHeaders = (Option<HashMap<String, String>>, Option<Value>);

/// The rows one query replays, with the handler of the run's workflow.
pub struct QueryReplay {
    rows: ReplayInput,
    handler: WorkflowHandlerFn,
    history_policy: WorkflowHistoryPolicy,
    /// The runtime's app state, so `ctx.state::<T>()` matches the drive
    /// (issue #2467).
    shared_state: SharedState,
    /// The declarative `#[query]` handlers of the run's workflow (issue
    /// #2468).
    queries: Vec<QueryHandlerInfo>,
}

impl QueryReplay {
    /// Read the rows a query of `exec` needs.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, and
    /// [`SqliteError::UnknownWorkflow`] for an unregistered workflow. Returns
    /// a persistence error if a row cannot be read.
    pub fn load(
        conn: &Connection,
        workflows: &autumn_harvest::workflow_table::WorkflowTable<WorkflowHandlerFn>,
        queries: &HashMap<String, Vec<QueryHandlerInfo>>,
        history_policy: WorkflowHistoryPolicy,
        shared_state: SharedState,
        exec: ExecutionId,
    ) -> SqliteResult<Self> {
        let rows = ReplayInput::load_installed(conn, exec)?;
        let handler = *workflows
            .get(&rows.workflow_name)
            .ok_or_else(|| SqliteError::UnknownWorkflow(rows.workflow_name.clone()))?;
        let queries = queries
            .get(&rows.workflow_name)
            .cloned()
            .unwrap_or_default();
        Ok(Self {
            rows,
            handler,
            history_policy,
            shared_state,
            queries,
        })
    }

    /// Replay the run to its frontier, then call the query `name`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::QueryNotFound`], [`SqliteError::QueryFailed`],
    /// [`SqliteError::QueryPanicked`], [`SqliteError::QueryTimedOut`] or
    /// [`SqliteError::QueryUnavailable`].
    pub async fn run(
        self,
        name: String,
        args: Value,
        timeout: Duration,
        metrics: &dyn MetricsRecorder,
    ) -> SqliteResult<Value> {
        let exec = self.rows.exec;
        // On the heap, the replay adds only a pointer to this frame and to
        // the future of each caller in a debug build.
        let (ctx, name) = boxed(|| self.replay(name, timeout)).await?;
        // The metric times the handler, not the replay, as the Postgres
        // route does.
        let start = std::time::Instant::now();
        // The core does not catch a panic in an imperative handler. Catch it
        // here, so the panic does not reach the caller.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            ctx.execute_query_with_args(&name, args)
        }));
        // A panic records nothing, as a panic in the Postgres route does.
        if let Ok(answer) = &result {
            emit_query_completed(metrics, &name, start.elapsed().as_secs_f64(), answer);
        }
        handler_result(exec, name, result)
    }

    /// Replay the run to its frontier, then list the names of its query
    /// handlers, sorted. The list holds the imperative and the declarative
    /// handlers, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns the replay refusals of [`run`](Self::run). Each one names the
    /// query `history replay`, as the Postgres hydrate does.
    pub async fn names(self, timeout: Duration) -> SqliteResult<Vec<String>> {
        let (ctx, _) = boxed(|| self.replay("history replay".to_string(), timeout)).await?;
        let mut names = ctx.list_query_names();
        names.sort();
        Ok(names)
    }

    /// Replay the run to its frontier for the query `name`, and refuse a
    /// replay that cannot serve it.
    async fn replay(
        self,
        name: String,
        timeout: Duration,
    ) -> SqliteResult<(WorkflowContext, String)> {
        let exec = self.rows.exec;
        let terminal = self.rows.terminal;
        let sealed = terminal && history_reached_terminal_seal(&self.rows.history);
        let (ctx, input) = self
            .rows
            .into_context(self.shared_state, self.history_policy);
        // A declarative handler answers when no imperative one has the name,
        // as on Postgres (issue #2468).
        for query in &self.queries {
            ctx.register_declarative_query_handler(query);
        }

        // On the heap, the drive adds only a pointer to this frame in a debug
        // build.
        let outcome = boxed(|| drive_query_replay_async(&ctx, self.handler, input, timeout)).await;
        let refusal = if terminal {
            terminal_refusal(&ctx, outcome, sealed)
        } else {
            running_refusal(&ctx, outcome)
        };
        if let Some(refusal) = refusal {
            return Err(refusal.into_error(exec, name, timeout));
        }
        Ok((ctx, name))
    }
}

/// The `details` of a replay panic. The core logs the panic message.
const REPLAY_PANIC: &str = "the workflow handler panicked during the query replay";

/// Why a replay cannot serve a query.
enum Refusal {
    TimedOut,
    Panicked,
    Unavailable(&'static str),
    Diverged(String),
}

impl Refusal {
    fn into_error(self, execution_id: ExecutionId, name: String, timeout: Duration) -> SqliteError {
        match self {
            Self::TimedOut => SqliteError::QueryTimedOut {
                execution_id,
                name,
                timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
            },
            Self::Panicked => SqliteError::QueryPanicked {
                execution_id,
                name,
                details: REPLAY_PANIC.to_string(),
            },
            Self::Unavailable(details) => SqliteError::QueryUnavailable {
                execution_id,
                name,
                details: details.to_string(),
            },
            Self::Diverged(details) => SqliteError::NonDeterministic {
                execution_id,
                details,
            },
        }
    }
}

/// A running run serves the state at its frontier. This matches the
/// in-process Postgres query.
///
/// A drive of drifted code returns `NonDeterministic` and keeps the history.
/// A query on the same run returns the same error. It does not serve the
/// state that the new code rebuilds.
fn running_refusal(ctx: &WorkflowContext, outcome: QueryReplayOutcome) -> Option<Refusal> {
    match outcome {
        QueryReplayOutcome::TimedOut => Some(Refusal::TimedOut),
        QueryReplayOutcome::Panicked => Some(Refusal::Panicked),
        QueryReplayOutcome::ReachedTerminal | QueryReplayOutcome::Suspended => {
            if let Some(nd) = ctx.take_nd_details() {
                return Some(Refusal::Diverged(divergence(&nd)));
            }
            // The worker runs the same check at each suspension (issue
            // #1791). It counts command events only, so a pending signal or
            // result is not drift.
            ctx.first_unconsumed_command_event()
                .map(|(index, recorded)| {
                    Refusal::Diverged(format!(
                        "the query replay skipped the recorded {recorded} at event {index}"
                    ))
                })
        }
    }
}

/// Describe a divergence that the replay recorded.
fn divergence(nd: &NonDeterministicDetails) -> String {
    let at = nd
        .event_index
        .map_or_else(|| "an unknown event".to_string(), |i| format!("event {i}"));
    format!(
        "the query replay diverged from the recorded history at {at}: expected {}, got {}",
        nd.expected.as_deref().unwrap_or("?"),
        nd.actual.as_deref().unwrap_or("?"),
    )
}

/// A terminal run serves the state at its recorded end. The core classifier
/// decides, as on the Postgres HTTP path (issue #612).
///
/// One more check is specific to this backend. A seal for an unsupported
/// feature or a history cap rolls back the last cycle, side effects included.
/// The replay then mints new side-effect values past the recorded end. Each
/// query would see different values, so the query refuses.
fn terminal_refusal(
    ctx: &WorkflowContext,
    outcome: QueryReplayOutcome,
    sealed: bool,
) -> Option<Refusal> {
    match classify_terminal_query(outcome, sealed, ctx.history_has_unconsumed_events()) {
        TerminalQueryDecision::TimedOut => Some(Refusal::TimedOut),
        TerminalQueryDecision::HistoryUnavailable => Some(Refusal::Unavailable(match outcome {
            QueryReplayOutcome::Panicked => REPLAY_PANIC,
            _ => "the replay diverged from the recorded history",
        })),
        TerminalQueryDecision::Serve if ctx.take_nd_details().is_some() => Some(
            Refusal::Unavailable("the replay diverged from the recorded history"),
        ),
        TerminalQueryDecision::Serve => {
            let minted = ctx.drain_commands().iter().any(|c| {
                matches!(
                    c,
                    WorkflowCommand::RecordSideEffect { .. } | WorkflowCommand::RecordMarker { .. }
                )
            });
            minted.then_some(Refusal::Unavailable(
                "the replay ran past the recorded end and minted unrecorded side-effect values",
            ))
        }
    }
}

/// Map the handler call to the typed query errors.
fn handler_result(
    execution_id: ExecutionId,
    name: String,
    result: std::thread::Result<Result<Value, HarvestError>>,
) -> SqliteResult<Value> {
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(HarvestError::QueryHandlerNotFound(_))) => {
            Err(SqliteError::QueryNotFound { execution_id, name })
        }
        // Only a declarative handler gives this (issue #2468).
        Ok(Err(HarvestError::QueryHandlerPanicked(details))) => Err(SqliteError::QueryPanicked {
            execution_id,
            name,
            details,
        }),
        Err(payload) => Err(SqliteError::QueryPanicked {
            execution_id,
            name,
            details: autumn_harvest::error::panic_message(payload),
        }),
        Ok(Err(HarvestError::QueryHandlerFailed(details))) => Err(SqliteError::QueryFailed {
            execution_id,
            name,
            details,
        }),
        Ok(Err(other)) => Err(SqliteError::QueryFailed {
            execution_id,
            name,
            details: other.to_string(),
        }),
    }
}
