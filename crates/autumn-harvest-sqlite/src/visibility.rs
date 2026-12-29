//! List and describe executions (issue #2027).
//!
//! [`SqliteRuntime`](crate::SqliteRuntime) and [`SqliteReader`] both expose
//! these reads. The reader opens the file `READ_ONLY` and takes no writer lock.

use std::path::Path;

use autumn_harvest::ExecutionId;
use jiff::Timestamp;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags, Row, ToSql};
use serde_json::{Map, Value};

use crate::error::{SqliteError, SqliteResult};
use crate::filter_expr::{FilterExpr, FilterValue};
use crate::llm_ledger::LlmLedgerRow;

/// The page size when [`ExecutionFilter::limit`] is `None`.
pub const DEFAULT_LIST_LIMIT: u32 = 100;

/// The largest page. A larger [`ExecutionFilter::limit`] is cut to this.
pub const MAX_LIST_LIMIT: u32 = 1000;

/// The most states, and separately the most search attributes, one filter
/// can hold. A larger list is [`SqliteError::InvalidFilter`].
pub const MAX_FILTER_TERMS: usize = 64;

/// How long a reader waits for the writer's transaction to commit.
const BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The columns a file can lack. An older file reads each one as NULL.
///
/// `exec_id`, `workflow_name` and `state` are not here. Every file has them,
/// so a query fails on a table without them.
const OPTIONAL_COLUMNS: [&str; 27] = [
    "workflow_id",
    "started_at",
    "closed_at",
    "search_attrs",
    "memo",
    "nd_blocked_at",
    "nd_block_reason",
    "nd_block_count",
    "queue_name",
    "input_json",
    "output_json",
    "error",
    "start_source",
    "start_source_ref",
    "owner",
    "severity",
    "triage_note",
    "legal_hold_set_at",
    "legal_hold_until",
    "legal_hold_reason",
    "legal_hold_actor",
    "sla_ms",
    "sla_deadline_at",
    "sla_breached",
    "sla_breached_at",
    "tenant",
    "assigned_build_id",
];

/// The columns that a describe reads after the columns of a summary, in
/// the order that `description` reads them.
const PAYLOAD_COLUMNS: [&str; 16] = [
    "input_json",
    "output_json",
    "error",
    "owner",
    "severity",
    "triage_note",
    "legal_hold_set_at",
    "legal_hold_until",
    "legal_hold_reason",
    "legal_hold_actor",
    "sla_ms",
    "sla_deadline_at",
    "sla_breached",
    "sla_breached_at",
    "tenant",
    "assigned_build_id",
];

/// One stored field, read without failing its row.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Stored<T> {
    /// The field holds a value of the expected type.
    Value(T),
    /// The field is NULL, or the file has no such column.
    Null,
    /// The field holds a value this backend cannot read.
    ///
    /// A value in another storage class is unreadable. So is text that is not
    /// UTF-8, or JSON that does not parse.
    Unreadable,
}

impl<T> Stored<T> {
    /// The value, or `None` for [`Stored::Null`] and [`Stored::Unreadable`].
    pub const fn value(&self) -> Option<&T> {
        match self {
            Self::Value(value) => Some(value),
            Self::Null | Self::Unreadable => None,
        }
    }

    /// The owned value, or `None` for [`Stored::Null`] and
    /// [`Stored::Unreadable`].
    pub fn into_value(self) -> Option<T> {
        match self {
            Self::Value(value) => Some(value),
            Self::Null | Self::Unreadable => None,
        }
    }

    /// Is the field [`Stored::Unreadable`]?
    pub const fn is_unreadable(&self) -> bool {
        matches!(self, Self::Unreadable)
    }
}

/// The position of one row in a listing.
///
/// [`ExecutionFilter::before`] takes it to read the next page. It is the
/// table `rowid`, which grows in insert order. A `VACUUM` can renumber it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct ListCursor(i64);

impl ListCursor {
    /// A cursor from its raw value, as [`ListCursor::raw`] gave it.
    #[must_use]
    pub const fn from_raw(raw: i64) -> Self {
        Self(raw)
    }

    /// The raw value, to carry the cursor outside this process.
    #[must_use]
    pub const fn raw(self) -> i64 {
        self.0
    }
}

/// The order of a listing.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum ListOrder {
    /// The newest row first.
    #[default]
    NewestFirst,
    /// The oldest row first.
    OldestFirst,
}

/// Which executions a listing returns. All set filters combine with AND.
///
/// A name, a state and a workflow id are matched by their bytes. A value
/// stored in the wrong storage class therefore still matches.
// Each bool is one opt-in filter, as in the Postgres `WorkflowFilters`. An
// enum would hide the map from a list key to a field.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct ExecutionFilter {
    /// Only runs of this workflow.
    pub workflow_name: Option<String>,
    /// Only the run with this execution id.
    pub exec_id: Option<String>,
    /// Only runs with exactly this business workflow id.
    pub workflow_id: Option<String>,
    /// Only runs whose business workflow id starts with these bytes.
    pub workflow_id_prefix: Option<String>,
    /// Only runs whose execution id starts with this text, in any letter
    /// case. A `%` or a `_` in it matches as in a SQL `LIKE`, and a `\`
    /// escapes the next character, as the Postgres `ILIKE` does.
    pub exec_id_prefix: Option<String>,
    /// Only runs in one of these states. An empty list matches every state.
    pub states: Vec<String>,
    /// Only runs that started at or after this time.
    pub started_after: Option<Timestamp>,
    /// Only runs that started before this time.
    pub started_before: Option<Timestamp>,
    /// Only runs whose search attribute equals each value.
    ///
    /// A value must be a JSON string, number, boolean or `null`. Numbers
    /// compare as numbers, so `1` matches `1.0`.
    pub search_attributes: Vec<(String, Value)>,
    /// Only runs with this start source. `unknown` also matches a run
    /// with no source, as the Postgres list does.
    pub start_source: Option<String>,
    /// Only runs that pass each expression. The tests are those of the
    /// Postgres `search_attr_filter` and `filter` keys.
    pub expressions: Vec<FilterExpr>,
    /// Only runs with exactly this triage owner.
    pub owner: Option<String>,
    /// Only runs with exactly this triage severity.
    pub severity: Option<String>,
    /// Only runs under a legal hold that is active at this time.
    pub legal_hold_at: Option<Timestamp>,
    /// Only runs that breached their SLA. `false` matches every run.
    pub sla_breached: bool,
    /// Only `RUNNING` runs that a replay divergence blocks. `false` matches
    /// every run.
    pub nd_blocked: bool,
    /// Only runs with no event recorded at or after this time. An event
    /// with no time counts as older.
    pub no_progress_since: Option<Timestamp>,
    /// Only runs with at least this many events. `None` and zero match
    /// every run.
    pub min_history_events: Option<u64>,
    /// Only runs in a state that is not terminal. The terminal states are
    /// those of `autumn_harvest::erase::TERMINAL_STATES`.
    pub live_only: bool,
    /// Leave out the runs of the synthetic liveness canary, as the Postgres
    /// run list does. `false` keeps them.
    pub exclude_canaries: bool,
    /// With `exclude_canaries`, still keep the canary runs of these
    /// workflow names. The Postgres list keeps the canary names that a
    /// filter names with `=` or `IN`.
    pub canary_names: Vec<String>,
    /// Only rows past this cursor, in the order of the listing. `None`
    /// reads from the first row of that order.
    pub before: Option<ListCursor>,
    /// The order of the rows. The default reads the newest row first.
    pub order: ListOrder,
    /// The page size. `None` is [`DEFAULT_LIST_LIMIT`].
    pub limit: Option<u32>,
}

impl ExecutionFilter {
    /// A filter that matches every execution.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Only runs of `name`.
    #[must_use]
    pub fn workflow_name(mut self, name: impl Into<String>) -> Self {
        self.workflow_name = Some(name.into());
        self
    }

    /// Only the run with the execution id `exec_id`.
    #[must_use]
    pub fn exec_id(mut self, exec_id: impl Into<String>) -> Self {
        self.exec_id = Some(exec_id.into());
        self
    }

    /// Only runs with exactly the business workflow id `id`.
    #[must_use]
    pub fn workflow_id(mut self, id: impl Into<String>) -> Self {
        self.workflow_id = Some(id.into());
        self
    }

    /// Only runs whose business workflow id starts with `prefix`.
    #[must_use]
    pub fn workflow_id_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.workflow_id_prefix = Some(prefix.into());
        self
    }

    /// Only runs whose execution id starts with `prefix`, in any letter
    /// case.
    #[must_use]
    pub fn exec_id_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.exec_id_prefix = Some(prefix.into());
        self
    }

    /// Only runs that pass `expr`. Several expressions combine with AND.
    #[must_use]
    pub fn expression(mut self, expr: FilterExpr) -> Self {
        self.expressions.push(expr);
        self
    }

    /// Only runs with the start source `source`. `unknown` also matches a
    /// run with no source.
    #[must_use]
    pub fn start_source(mut self, source: impl Into<String>) -> Self {
        self.start_source = Some(source.into());
        self
    }

    /// Also match runs in `state`.
    #[must_use]
    pub fn state(mut self, state: impl Into<String>) -> Self {
        self.states.push(state.into());
        self
    }

    /// Only runs that started at or after `at`.
    #[must_use]
    pub const fn started_after(mut self, at: Timestamp) -> Self {
        self.started_after = Some(at);
        self
    }

    /// Only runs that started before `at`.
    #[must_use]
    pub const fn started_before(mut self, at: Timestamp) -> Self {
        self.started_before = Some(at);
        self
    }

    /// Only runs whose search attribute `key` equals `value`.
    #[must_use]
    pub fn search_attribute(mut self, key: impl Into<String>, value: Value) -> Self {
        self.search_attributes.push((key.into(), value));
        self
    }

    /// Only runs with the triage owner `owner`.
    #[must_use]
    pub fn owner(mut self, owner: impl Into<String>) -> Self {
        self.owner = Some(owner.into());
        self
    }

    /// Only runs with the triage severity `severity`.
    #[must_use]
    pub fn severity(mut self, severity: impl Into<String>) -> Self {
        self.severity = Some(severity.into());
        self
    }

    /// Only runs under a legal hold that is active at `now`. A hold is
    /// active when it is set and its end, if any, is after `now`.
    #[must_use]
    pub const fn legal_hold_at(mut self, now: Timestamp) -> Self {
        self.legal_hold_at = Some(now);
        self
    }

    /// Only runs that breached their SLA, as the Postgres list filter
    /// `sla_breached=true` keeps them.
    #[must_use]
    pub const fn sla_breached(mut self) -> Self {
        self.sla_breached = true;
        self
    }

    /// Only `RUNNING` runs that a replay divergence blocks, as the Postgres
    /// list filter `nd_blocked=true` keeps them. A cancel or a terminate
    /// keeps a stale marker on the ended run, so the filter leaves it out.
    #[must_use]
    pub const fn nd_blocked(mut self) -> Self {
        self.nd_blocked = true;
        self
    }

    /// Only runs with at least `count` events. Zero matches every run.
    #[must_use]
    pub const fn min_history_events(mut self, count: u64) -> Self {
        self.min_history_events = Some(count);
        self
    }

    /// Only runs in a state that is not terminal.
    #[must_use]
    pub const fn live_only(mut self) -> Self {
        self.live_only = true;
        self
    }

    /// Leave out the runs of the synthetic liveness canary.
    #[must_use]
    pub const fn exclude_canaries(mut self) -> Self {
        self.exclude_canaries = true;
        self
    }

    /// Only rows past `cursor`, in the order of the listing.
    #[must_use]
    pub const fn before(mut self, cursor: ListCursor) -> Self {
        self.before = Some(cursor);
        self
    }

    /// Read the rows in `order`.
    #[must_use]
    pub const fn order(mut self, order: ListOrder) -> Self {
        self.order = order;
        self
    }

    /// At most `limit` rows. The limit is cut to the range 1 to
    /// [`MAX_LIST_LIMIT`].
    #[must_use]
    pub const fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }
}

/// One execution as a listing shows it. It carries no payload.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExecutionSummary {
    /// The position of this row. Pass it to [`ExecutionFilter::before`].
    pub cursor: ListCursor,
    /// The execution id.
    pub exec_id: Stored<String>,
    /// The workflow name.
    pub workflow_name: Stored<String>,
    /// The business workflow id.
    pub workflow_id: Stored<String>,
    /// The state, such as `RUNNING` or `COMPLETED`.
    pub state: Stored<String>,
    /// The `WorkflowStarted` time. A row written before issue #2027 has none.
    pub started_at: Stored<Timestamp>,
    /// The time of the terminal write. A running run has none.
    pub closed_at: Stored<Timestamp>,
    /// The search attributes, as a JSON object.
    pub search_attributes: Stored<Map<String, Value>>,
    /// The memo that the start set.
    pub memo: Stored<Value>,
    /// The time of the last replay divergence that blocked the run. A run
    /// that is not blocked has none.
    pub nd_blocked_at: Stored<Timestamp>,
    /// The divergence error of that block.
    pub nd_block_reason: Stored<String>,
    /// The blocks since the last clean cycle. An older file has none.
    pub nd_block_count: Stored<i64>,
    /// The task queue of the run. An older file has none.
    pub queue_name: Stored<String>,
    /// How the run started, such as `rerun` or `fork`. A run of an older
    /// file has none.
    pub start_source: Stored<String>,
    /// The run or the schedule that this run started from, if any.
    pub start_source_ref: Stored<String>,
}

impl ExecutionSummary {
    /// The execution id, when it is readable and parses.
    #[must_use]
    pub fn execution_id(&self) -> Option<ExecutionId> {
        self.exec_id.value().and_then(|id| id.parse().ok())
    }
}

/// One execution with its payloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionDescription {
    /// The fields a listing shows.
    pub summary: ExecutionSummary,
    /// The workflow input, as the stored JSON text.
    pub input_json: Stored<String>,
    /// The workflow output, as the stored JSON text. A run that did not
    /// complete has none.
    pub output_json: Stored<String>,
    /// The failure, cancel or terminate reason.
    pub error: Stored<String>,
    /// How the run started, such as `rerun` or `fork`. An ordinary start
    /// on this backend has none.
    pub start_source: Stored<String>,
    /// The run that this run started from, if any.
    pub start_source_ref: Stored<String>,
    /// The triage owner tag.
    pub owner: Stored<String>,
    /// The triage severity tag.
    pub severity: Stored<String>,
    /// The triage note.
    pub triage_note: Stored<String>,
    /// When the legal hold was placed. A run with no hold has none.
    pub legal_hold_set_at: Stored<Timestamp>,
    /// When the legal hold ends. A hold with no end has none.
    pub legal_hold_until: Stored<Timestamp>,
    /// The reason of the legal hold.
    pub legal_hold_reason: Stored<String>,
    /// Who placed the legal hold.
    pub legal_hold_actor: Stored<String>,
    /// The soft SLA budget in milliseconds. A run with no SLA has none.
    pub sla_ms: Stored<i64>,
    /// The SLA deadline. A run with no SLA has none.
    pub sla_deadline_at: Stored<Timestamp>,
    /// Whether a drive pass saw the run pass its SLA deadline.
    pub sla_breached: Stored<bool>,
    /// When the breach scan flagged the run. A run with no breach has none.
    pub sla_breached_at: Stored<Timestamp>,
    /// The verified tenant of the run (issue #1977). A run with no tenant
    /// has none.
    pub tenant: Stored<String>,
    /// The build of the run, as the Postgres `assigned_build_id` holds it.
    /// A run that any build runs has none.
    pub assigned_build_id: Stored<String>,
}

/// One page of a listing, newest first.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExecutionPage {
    /// The rows of this page.
    pub executions: Vec<ExecutionSummary>,
    /// The cursor of the next page, or `None` when no row is left.
    pub next: Option<ListCursor>,
}

/// A read-only handle on a database file (issue #2027).
///
/// It opens the file `READ_ONLY` and takes no writer lock, so it works beside
/// a live [`SqliteRuntime`](crate::SqliteRuntime). It cannot migrate a file.
/// A column that an older file does not have reads as [`Stored::Null`].
pub struct SqliteReader {
    pub(crate) conn: Connection,
}

impl SqliteReader {
    /// Open the database at `path` for reading.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the file cannot be opened.
    pub fn open(path: impl AsRef<Path>) -> SqliteResult<Self> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        // A read waits this long for the writer to commit, as the runtime's
        // own connection does.
        conn.busy_timeout(BUSY_TIMEOUT)?;
        crate::codec::install_identity(&conn)?;
        Ok(Self { conn })
    }

    /// Set the payload codecs of this reader.
    ///
    /// [`load_history`](Self::load_history) and
    /// [`replay_input`](Self::replay_input) then decode with them. The
    /// history page and the timed history serve the stored rows, as the
    /// Postgres operator reads do. The default codecs are the identity
    /// codecs, so a full load fails on an envelope of another codec.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when `SQLite` refuses the codec
    /// functions.
    pub fn set_payload_codecs(
        &self,
        codecs: autumn_harvest::payload_codec::PayloadCodecs,
    ) -> SqliteResult<()> {
        crate::codec::install(&self.conn, codecs)
    }

    /// Set the payload codecs and the payload store of this reader.
    ///
    /// [`load_history`](Self::load_history) and
    /// [`replay_input`](Self::replay_input) then also read each offloaded
    /// payload back from the store, as a runtime with the same store does.
    /// With no store, a reference stays as it is.
    ///
    /// # Errors
    ///
    /// As [`set_payload_codecs`](Self::set_payload_codecs).
    pub fn set_payload_store(
        &self,
        codecs: autumn_harvest::payload_codec::PayloadCodecs,
        offloader: Option<std::sync::Arc<autumn_harvest::payload_store::PayloadOffloader>>,
    ) -> SqliteResult<()> {
        crate::codec::install_with_store(&self.conn, codecs, offloader)
    }

    /// Decode one stored codec-column cell with the codecs of this reader.
    ///
    /// A cell with no envelope comes back as it is. A client read of a run
    /// result uses it, as the Postgres `WorkflowHandle` decodes with its own
    /// codecs. An operator read keeps the stored cell.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when a codec cannot decode the cell.
    pub fn decode_column(&self, cell: &serde_json::Value) -> SqliteResult<serde_json::Value> {
        let text: String = self
            .conn
            .prepare_cached("SELECT harvest_decode_column(?1)")?
            .query_row([cell.to_string()], |row| row.get(0))?;
        Ok(serde_json::from_str(&text)?)
    }

    /// Calls `observe` after each statement that this reader finishes, as
    /// [`SqliteRuntime::observe_statements`](crate::SqliteRuntime::observe_statements)
    /// does for a runtime.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when `SQLite` refuses the trace
    /// callback.
    pub fn observe_statements<F>(&mut self, observe: F) -> SqliteResult<()>
    where
        F: FnMut(&crate::StatementTrace<'_>) + Send + 'static,
    {
        crate::statement_trace::observe(&mut self.conn, observe)
    }

    /// One page of executions, newest first, with no payloads.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::InvalidSearchAttribute`] for a filter value that
    /// is not a JSON primitive. Returns [`SqliteError::Sqlite`] if the query
    /// fails.
    pub fn list_executions(&self, filter: &ExecutionFilter) -> SqliteResult<ExecutionPage> {
        list(&self.conn, filter)
    }

    /// The run of the `(workflow_name, workflow_id)` chain in this file that
    /// holds the signal key `key`, if any. It reads as
    /// [`SqliteRuntime::signal_key_holder`](crate::SqliteRuntime::signal_key_holder)
    /// does, so a process that does not drive the file can check it.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn signal_key_holder(
        &self,
        workflow_name: &str,
        workflow_id: &str,
        key: &str,
    ) -> SqliteResult<Option<ExecutionId>> {
        crate::store::find_signal_key_in_chain(&self.conn, workflow_name, workflow_id, key)
    }

    /// Each open run that made no progress since `query.since`, with the
    /// reason that it waits.
    ///
    /// # Errors
    ///
    /// The errors of [`list_executions`](Self::list_executions), and
    /// [`SqliteError::Sqlite`] if a fact read fails.
    pub fn stalled(&self, query: &crate::StalledQuery) -> SqliteResult<Vec<crate::StalledRun>> {
        crate::stalled::stalled(&self.conn, query)
    }

    /// The number of runs that [`stalled`](Self::stalled) returns for
    /// `query`, at most `cap`. The read stops at `cap`.
    ///
    /// # Errors
    ///
    /// The errors of [`stalled`](Self::stalled).
    pub fn count_stalled(&self, query: &crate::StalledQuery, cap: i64) -> SqliteResult<i64> {
        crate::stalled::count_stalled(&self.conn, query, cap)
    }

    /// Each live run with at least `query.min_events` events, the largest
    /// history first.
    ///
    /// # Errors
    ///
    /// The errors of [`list_executions`](Self::list_executions), and
    /// [`SqliteError::Sqlite`] if a count fails.
    pub fn history_bloat(&self, query: &crate::BloatQuery) -> SqliteResult<Vec<crate::BloatRun>> {
        crate::bloat::history_bloat(&self.conn, query)
    }

    /// The newest state snapshot of the entity key `(workflow_name,
    /// workflow_id)`, from the projection (issue #2259). `None` when the
    /// key recorded no snapshot since the projection exists, or on a file
    /// that no runtime of this version opened yet. The caller then reads the
    /// history.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails, and
    /// [`SqliteError::Json`] if a stored snapshot is not JSON.
    pub fn entity_state(
        &self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> SqliteResult<Option<crate::EntityStateRow>> {
        if !crate::entity_state::exists(&self.conn)? {
            return Ok(None);
        }
        crate::entity_state::read(&self.conn, workflow_name, workflow_id)
    }

    /// Call `visit` once for each row of one page, newest first.
    ///
    /// Each row carries its payloads. Only one row is in memory at a time.
    /// Returns the cursor of the next page. The read holds one snapshot until
    /// it returns, so a slow `visit` stops the WAL file from shrinking.
    ///
    /// # Errors
    ///
    /// The errors of [`list_executions`](Self::list_executions).
    pub fn visit_executions(
        &self,
        filter: &ExecutionFilter,
        visit: impl FnMut(ExecutionDescription),
    ) -> SqliteResult<Option<ListCursor>> {
        visit_rows(&self.conn, filter, visit)
    }

    /// One execution with its payloads.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the query fails.
    pub fn describe(&self, exec: ExecutionId) -> SqliteResult<ExecutionDescription> {
        describe(&self.conn, exec)
    }

    /// The event history of `exec`, oldest first (issue #2467). See
    /// [`SqliteRuntime::load_history`](crate::SqliteRuntime::load_history).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the query fails, and
    /// [`SqliteError::Corrupt`] for a row that does not parse.
    pub fn load_history(
        &self,
        exec: ExecutionId,
    ) -> SqliteResult<Vec<autumn_harvest::WorkflowEvent>> {
        let history = crate::store::load_history(&self.conn, exec)?;
        if history.is_empty() && !crate::store::execution_exists(&self.conn, exec)? {
            return Err(SqliteError::ExecutionNotFound(exec));
        }
        Ok(history)
    }

    /// Every schedule that moved off this file, by workflow name. See
    /// [`SqliteRuntime::schedule_handoffs`](crate::SqliteRuntime::schedule_handoffs).
    ///
    /// A standby process reads them, because a sibling drives the file.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a stored value that does not
    /// parse, and [`SqliteError::Sqlite`] if the query fails.
    pub fn schedule_handoffs(&self) -> SqliteResult<Vec<crate::ScheduleHandoff>> {
        crate::schedule_handoff::list(&self.conn)
    }

    /// The schedule names and the handoff rows of this file, from one
    /// snapshot.
    ///
    /// A standby process reads it while a sibling drives the file. Its slot
    /// files take the moved state only once the handoff is complete.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a stored value that does not
    /// parse, and [`SqliteError::Sqlite`] if the query fails.
    pub fn schedule_handoff_state(&self) -> SqliteResult<crate::ScheduleHandoffState> {
        crate::schedule_handoff::state(&self.conn)
    }

    /// One page of the event history of `exec`, oldest first (issue #2489).
    ///
    /// It follows the Postgres cursor contract. See
    /// [`HistoryPage`](crate::HistoryPage) for the ids.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the query fails, and a JSON error for a row
    /// that does not parse.
    pub fn history_page(
        &self,
        exec: ExecutionId,
        filter: &crate::HistoryFilter,
    ) -> SqliteResult<crate::HistoryPage> {
        crate::history_page::history_page(&self.conn, exec, filter)
    }

    /// The run that holds the key `(workflow_name, workflow_id)` in this
    /// file, and its state.
    ///
    /// A run holds its key in each state except `CONTINUED_AS_NEW` and
    /// `TERMINATED`, as the reuse check of a start reads it.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn key_holder(
        &self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> SqliteResult<Option<(ExecutionId, String)>> {
        crate::store::find_active_execution_by_key(&self.conn, workflow_name, workflow_id)
    }

    /// The run that `exec` continued as, or the retry that it started, if
    /// any (issue #2489). See
    /// [`SqliteRuntime::successor`](crate::SqliteRuntime::successor).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the query fails.
    pub fn successor(&self, exec: ExecutionId) -> SqliteResult<Option<ExecutionId>> {
        crate::store::successor(&self.conn, exec)
    }

    /// The verified tenant of `exec`, or `None` for a run with no tenant
    /// (issue #1977).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the query fails.
    pub fn run_tenant(&self, exec: ExecutionId) -> SqliteResult<Option<String>> {
        crate::store::run_tenant(&self.conn, exec)
    }

    /// The parent run of `exec`, if it is a child run (issue #2489).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the query fails.
    pub fn parent(&self, exec: ExecutionId) -> SqliteResult<Option<ExecutionId>> {
        if !crate::store::execution_exists(&self.conn, exec)? {
            return Err(SqliteError::ExecutionNotFound(exec));
        }
        Ok(crate::store::parent_link(&self.conn, exec)?.map(|(parent, _)| parent))
    }

    /// The cost ledger rows of `exec` (issue #2275). See
    /// [`SqliteRuntime::llm_ledger`](crate::SqliteRuntime::llm_ledger).
    ///
    /// A file from before issue #2275 has no ledger table, and the reader
    /// cannot add it. Its runs read as having no rows.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the query fails, and
    /// [`SqliteError::Corrupt`] for a row that does not parse.
    pub fn llm_ledger(&self, exec: ExecutionId) -> SqliteResult<Vec<LlmLedgerRow>> {
        let rows = crate::llm_ledger::rows_of(&self.conn, exec)?;
        if rows.is_empty() && !crate::store::execution_exists(&self.conn, exec)? {
            return Err(SqliteError::ExecutionNotFound(exec));
        }
        Ok(rows)
    }

    /// The cost ledger rows in a window of `recorded_at` (issue #2275). See
    /// [`SqliteRuntime::llm_ledger_between`](crate::SqliteRuntime::llm_ledger_between).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails, and
    /// [`SqliteError::Corrupt`] for a row that does not parse.
    pub fn llm_ledger_between(
        &self,
        from: Timestamp,
        until: Timestamp,
    ) -> SqliteResult<Vec<LlmLedgerRow>> {
        crate::llm_ledger::rows_between(&self.conn, from, until)
    }

    /// The summed ledger spend of the runs whose search attribute `key`
    /// equals `value`, from `since` on (issue #2913).
    ///
    /// A row at or after `since` counts, with no upper bound. A child run
    /// counts when its own search attributes match. A total saturates at
    /// `i64::MAX`, as on Postgres. One statement reads the sum.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::InvalidSearchAttribute`] for a `value` that is
    /// not a JSON primitive. Returns [`SqliteError::Sqlite`] if the query
    /// fails.
    pub fn llm_spend_for_search_attribute(
        &self,
        key: &str,
        value: &Value,
        since: Timestamp,
    ) -> SqliteResult<autumn_harvest::llm_ledger::LedgerTotal> {
        crate::llm_ledger::spend_for_search_attribute(&self.conn, key, value, since)
    }

    /// Every named calendar, by name. See
    /// [`SqliteRuntime::list_calendars`](crate::SqliteRuntime::list_calendars).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn list_calendars(&self) -> SqliteResult<Vec<crate::CalendarRow>> {
        crate::calendar::list_calendars(&self.conn)
    }

    /// The calendar `name` and its excluded dates, if it exists. See
    /// [`SqliteRuntime::calendar`](crate::SqliteRuntime::calendar).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a stored date that does not
    /// parse, and [`SqliteError::Sqlite`] if a query fails.
    pub fn calendar(&self, name: &str) -> SqliteResult<Option<crate::CalendarDetail>> {
        crate::calendar::calendar_detail(&self.conn, name)
    }

    /// The schedule decisions that `filter` keeps, newest first. See
    /// [`SqliteRuntime::list_schedule_decisions`](crate::SqliteRuntime::list_schedule_decisions).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a damaged detail, or
    /// [`SqliteError::Sqlite`] if the read fails.
    pub fn list_schedule_decisions(
        &self,
        filter: &crate::DecisionFilter,
    ) -> SqliteResult<Vec<crate::ScheduleDecision>> {
        crate::schedule::decisions(&self.conn, filter)
    }

    /// The runs of the schedule `schedule`. See
    /// [`SqliteRuntime::schedule_runs`](crate::SqliteRuntime::schedule_runs).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a damaged row, or
    /// [`SqliteError::Sqlite`] if the read fails.
    pub fn schedule_runs(
        &self,
        schedule: &str,
        filter: &crate::ScheduleRunFilter,
    ) -> SqliteResult<Vec<crate::ScheduleRun>> {
        crate::schedule_runs::list(&self.conn, schedule, filter)
    }

    /// The newest backfill log row of each schedule. See
    /// [`SqliteRuntime::last_backfills`](crate::SqliteRuntime::last_backfills).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a damaged row, or
    /// [`SqliteError::Sqlite`] if the read fails.
    pub fn last_backfills(&self) -> SqliteResult<Vec<crate::BackfillLog>> {
        crate::schedule_backfill::last_backfills(&self.conn)
    }

    /// The scheduled runs of `schedule` by state. See
    /// [`SqliteRuntime::schedule_run_summary`](crate::SqliteRuntime::schedule_run_summary).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the read fails.
    pub fn schedule_run_summary(
        &self,
        schedule: &str,
        since: Option<jiff::Timestamp>,
        until: Option<jiff::Timestamp>,
    ) -> SqliteResult<Vec<crate::ScheduleRunCount>> {
        crate::schedule_runs::summary(&self.conn, schedule, since, until)
    }

    /// Every stored schedule, by workflow name (issue #2471). See
    /// [`SqliteRuntime::list_schedules`](crate::SqliteRuntime::list_schedules).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a stored value that does not
    /// parse, and [`SqliteError::Sqlite`] if the query fails.
    pub fn list_schedules(&self) -> SqliteResult<Vec<crate::ScheduleSummary>> {
        crate::schedule::list(&self.conn)
    }

    /// The stored operator override of the schedule of `workflow_name`, if
    /// any (issue #2471).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a stored override that does not
    /// parse, and [`SqliteError::Sqlite`] if the query fails.
    pub fn schedule_override(
        &self,
        workflow_name: &str,
    ) -> SqliteResult<Option<crate::ScheduleOverride>> {
        crate::schedule::load_override(&self.conn, workflow_name)
    }
}

/// The operator reads of the admission options.
impl SqliteReader {
    /// Each start that a debounce holds, by type and key.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn held_debounces(&self) -> SqliteResult<Vec<crate::HeldDebounce>> {
        crate::runtime::admission_status::held_debounces(&self.conn)
    }

    /// Each open event batch, by type and key.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn held_batches(&self) -> SqliteResult<Vec<crate::HeldBatch>> {
        crate::runtime::admission_status::held_batches(&self.conn)
    }

    /// The held throttle starts of each key at `now`, the largest backlog
    /// first. A start that expired at `now` is left out.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn throttle_backlog(
        &self,
        now: jiff::Timestamp,
    ) -> SqliteResult<Vec<crate::ThrottleBacklog>> {
        crate::runtime::admission_status::throttle_backlog(&self.conn, now.as_millisecond())
    }

    /// The bucket of the static start throttle of `workflow_name`, or `None`
    /// when no start or override made one.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn throttle_bucket(
        &self,
        workflow_name: &str,
    ) -> SqliteResult<Option<crate::ThrottleBucket>> {
        let bucket = autumn_harvest::throttle::bucket_key(workflow_name, "");
        crate::runtime::admission_status::throttle_bucket(&self.conn, &bucket)
    }

    /// Each token bucket, activity and start throttle, sorted by key.
    ///
    /// Postgres keeps both kinds in one table, so its list holds both.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn rate_limit_buckets(&self) -> SqliteResult<Vec<crate::RateLimitBucketRow>> {
        crate::rate_limit_admin::list_buckets(&self.conn)
    }

    /// The open runs of each concurrency key, as a supersede counts them.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn concurrency_usage(&self) -> SqliteResult<Vec<crate::ConcurrencyUsage>> {
        crate::runtime::admission_status::concurrency_usage(&self.conn)
    }

    /// The stock of each quota key, as a quota check counts it.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn quota_usage(&self) -> SqliteResult<Vec<crate::QuotaUsage>> {
        crate::runtime::admission_status::quota_usage(&self.conn)
    }
}

/// The operator reads of the management API (issue #2468).
impl SqliteReader {
    /// Every stored schedule override, by workflow name.
    ///
    /// A DAG schedule names its DAG. A row whose fields do not parse is
    /// listed with its text.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn schedule_overrides(&self) -> SqliteResult<Vec<crate::ScheduleOverrideRow>> {
        crate::admin_reads::schedule_overrides(&self.conn)
    }

    /// The pause time, reason and actor of the run `exec`. The Vantage
    /// timeline draws its pause band from them, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, and
    /// [`SqliteError::Sqlite`] if the query fails.
    pub fn pause_state(&self, exec: ExecutionId) -> SqliteResult<crate::PauseState> {
        let row = crate::pause::pause_row(&self.conn, exec)?;
        Ok(crate::PauseState {
            paused_at: row
                .paused_at
                .and_then(|at| Timestamp::from_microsecond(at).ok()),
            reason: row.reason,
            actor: row.actor,
        })
    }

    /// Each table of the current schema that the file lacks.
    /// A file that the runtime migrated lacks none.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn missing_schema_tables(&self) -> SqliteResult<Vec<String>> {
        crate::admin_reads::missing_schema_tables(&self.conn)
    }

    /// Each `version:` marker of each run, oldest run first.
    ///
    /// `workflow_name` and `change_id` narrow the rows when set.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn version_markers(
        &self,
        workflow_name: Option<&str>,
        change_id: Option<&str>,
    ) -> SqliteResult<Vec<crate::VersionMarkerRow>> {
        crate::version_reads::version_markers(&self.conn, workflow_name, change_id)
    }

    /// Each run of `workflow_name` with no `version:{change_id}` marker,
    /// oldest first. The retirement check counts these runs as version `0`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn runs_without_marker(
        &self,
        workflow_name: &str,
        change_id: &str,
    ) -> SqliteResult<Vec<crate::RunStartRow>> {
        crate::version_reads::runs_without_marker(&self.conn, workflow_name, change_id)
    }

    /// The open runs of each workflow type, by name, with up to `sample` of
    /// their ids. `workflow_name` narrows the rows to one type when set.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn open_runs_by_workflow(
        &self,
        workflow_name: Option<&str>,
        sample: usize,
    ) -> SqliteResult<Vec<crate::OpenRunCount>> {
        crate::version_reads::open_runs_by_workflow(&self.conn, workflow_name, sample)
    }

    /// The runs of the batch history export, newest history first.
    ///
    /// The order and the updated window use the time of the newest event of
    /// each run, as on Postgres. Ties go to the larger run id.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn history_export_rows(
        &self,
        filter: &crate::HistoryExportFilter,
    ) -> SqliteResult<Vec<crate::HistoryExportRow>> {
        crate::history_export::history_export_rows(&self.conn, filter)
    }

    /// The runs of the stratified history sample, by workflow type.
    ///
    /// Each type gives its first runs in the start order of `filter`, and
    /// each row counts the runs of its type. The global budget lowers the
    /// share of each type, but never below one run. A canary run never
    /// comes back.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn history_sample_rows(
        &self,
        filter: &crate::HistorySampleFilter,
    ) -> SqliteResult<Vec<crate::HistorySampleRow>> {
        crate::history_export::history_sample_rows(&self.conn, filter)
    }

    /// The running runs of the replay canary, newest first, with the replay
    /// input of each run. The input decodes with the codecs of this reader.
    ///
    /// `workflow_name` narrows the rows to one type, and `queue_name` to the
    /// runs of one queue, as on Postgres. A run of a name in `skipped` is
    /// left out. At most `limit` runs come back.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails. A history that
    /// the codecs of this reader cannot read fails the `replay` of its own
    /// sample only.
    pub fn canary_sample(
        &self,
        workflow_name: Option<&str>,
        queue_name: Option<&str>,
        skipped: &[String],
        limit: usize,
    ) -> SqliteResult<Vec<crate::CanarySample>> {
        crate::version_reads::canary_sample(&self.conn, workflow_name, queue_name, skipped, limit)
    }

    /// The running runs that the replay canary can sample, as
    /// [`canary_sample`](Self::canary_sample) reads them, with no history.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn canary_candidates(
        &self,
        workflow_name: Option<&str>,
        queue_name: Option<&str>,
        skipped: &[String],
        limit: usize,
    ) -> SqliteResult<Vec<crate::CanaryCandidate>> {
        crate::version_reads::canary_candidates(
            &self.conn,
            workflow_name,
            queue_name,
            skipped,
            limit,
        )
    }

    /// The newest runs of the synthetic liveness canary, at most `limit`.
    ///
    /// The newest close comes first, and an open run comes last. The read
    /// takes no payload.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn canary_rows(&self, limit: u32) -> SqliteResult<Vec<crate::CanaryRun>> {
        crate::admin_reads::canary_rows(&self.conn, limit)
    }

    /// The usage of each group in the window of `query`, by group name.
    /// It has the metrics of the Postgres usage report.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if a query fails.
    pub fn usage(&self, query: &crate::UsageQuery) -> SqliteResult<Vec<crate::UsageRow>> {
        crate::admin_reads::usage(&self.conn, query)
    }

    /// The summaries that match `query`, up to `limit` rows, as the
    /// Postgres `list_execution_summaries` reads them.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn list_summaries(
        &self,
        query: &autumn_harvest::retention::SummaryQuery,
        limit: u32,
    ) -> SqliteResult<Vec<crate::SummaryRow>> {
        crate::summaries::list(&self.conn, query, limit)
    }

    /// The number of runs per `(state, workflow_name)` group.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn count_executions(
        &self,
        filter: &crate::CountFilter,
    ) -> SqliteResult<Vec<crate::ExecutionCount>> {
        crate::operator::count(&self.conn, filter)
    }

    /// The activity task counts of each queue that has a live task, by
    /// queue name. A task is due when its run time is at or before `now`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn queue_task_counts(&self, now: Timestamp) -> SqliteResult<Vec<crate::QueueTaskCounts>> {
        crate::operator::queue_task_counts(&self.conn, now)
    }

    /// The `PENDING` activity tasks of each queue, with sample ids, as the
    /// Postgres queue coverage read gives them. `queue` keeps one queue.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn pending_queue_demand(
        &self,
        queue: Option<&str>,
    ) -> SqliteResult<Vec<crate::QueueDemand>> {
        crate::operator::pending_queue_demand(&self.conn, queue)
    }

    /// The activity tasks of the file that the task market holds, in
    /// publish order. `now` decides whether a claim may start each one.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn remote_tasks(&self, now: Timestamp) -> SqliteResult<Vec<crate::RemoteTaskRow>> {
        crate::operator::remote_tasks(&self.conn, now)
    }

    /// The claimable activity tasks of each queue, by queue name, as the
    /// Postgres shard health report counts them. A task is claimable when it
    /// is `PENDING`, due at `now`, inside its close deadline, not held, and
    /// its run is not `PAUSED`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn claimable_pending_by_queue(&self, now: Timestamp) -> SqliteResult<Vec<(String, i64)>> {
        crate::operator::claimable_pending_by_queue(&self.conn, now)
    }

    /// The age in seconds of the oldest claimable task of each queue in
    /// `queues`, as the Postgres `queue::oldest_pending_ages` reads it. The
    /// load shed sampler reads it.
    ///
    /// A task counts when a process may take it now: a `PENDING` task, or a
    /// market task that waits for a claim. It is due and inside its close
    /// deadline. No operator hold holds it, and its run is not `PAUSED`.
    /// Its concurrency key is under its cap. Its rate limit bucket holds a
    /// token, unless its activity is in `circuit_breaker_activities`, as at
    /// the claim.
    ///
    /// The age runs from the later of the run time and the first schedule.
    /// Workflows run on the driver, so no workflow task counts. A queue with
    /// no claimable task has no entry.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn oldest_pending_ages(
        &self,
        now: Timestamp,
        queues: &[String],
        circuit_breaker_activities: &[String],
    ) -> SqliteResult<Vec<(String, f64)>> {
        crate::operator::oldest_pending_ages(&self.conn, now, queues, circuit_breaker_activities)
    }

    /// The ids of the `RUNNING` activity tasks, in id order, at most
    /// `limit`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn running_task_ids(&self, limit: u32) -> SqliteResult<Vec<String>> {
        crate::operator::running_task_ids(&self.conn, limit)
    }

    /// The child runs of each of `parents`, oldest start first, as on
    /// Postgres. `limit` caps the rows over all parents.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails, and
    /// [`SqliteError::Corrupt`] for a row that does not parse.
    pub fn children(
        &self,
        parents: &[ExecutionId],
        limit: Option<u32>,
    ) -> SqliteResult<Vec<crate::ChildRun>> {
        crate::operator::children(&self.conn, parents, limit)
    }

    /// The parent of `exec` and its close policy, for a child run.
    ///
    /// The policy is `None` for an awaited child, and names the policy of a
    /// detached child, such as `abandon`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the query fails.
    pub fn parent_link(
        &self,
        exec: ExecutionId,
    ) -> SqliteResult<Option<(ExecutionId, Option<String>)>> {
        if !crate::store::execution_exists(&self.conn, exec)? {
            return Err(SqliteError::ExecutionNotFound(exec));
        }
        crate::store::parent_link(&self.conn, exec)
    }

    /// The children of `parents` that wait for their start in another file,
    /// oldest record first. `limit` caps the rows over all parents.
    ///
    /// A parent records a child for another slot file with a relay row in
    /// this file. Until the relay creates the child there, the relay row is
    /// all that any file holds of it. A lineage read shows it from here. A
    /// tree read passes its fetch window as `limit`, as on Postgres.
    ///
    /// # Errors
    ///
    /// The errors of [`children`](Self::children).
    pub fn pending_child_starts(
        &self,
        parents: &[ExecutionId],
        limit: Option<u32>,
    ) -> SqliteResult<Vec<crate::PendingChildStart>> {
        crate::operator::pending_child_starts(&self.conn, parents, limit)
    }

    /// One window of the children of `parents` that wait for their start
    /// in another file, for a children page. The order is newest record
    /// first, then highest child id. The rows come past the key of `page`,
    /// with its name filter.
    ///
    /// A children page lists its rows in this order, and a relay row stands
    /// in with its record time. So a page reads one window of a large relay
    /// backlog, as on Postgres.
    ///
    /// # Errors
    ///
    /// The errors of [`children`](Self::children).
    pub fn pending_child_starts_page(
        &self,
        parents: &[ExecutionId],
        page: &crate::PendingChildStartPage,
    ) -> SqliteResult<Vec<crate::PendingChildStart>> {
        crate::operator::pending_child_starts_page(&self.conn, parents, page)
    }

    /// The runs of `exec_ids` that this file holds, in one query.
    ///
    /// A tree level asks the target file of each relay row that it did not
    /// list, when the window of that file came back full. The answer shows whether the relay created the child already,
    /// as on Postgres.
    ///
    /// # Errors
    ///
    /// The errors of [`children`](Self::children).
    pub fn existing_executions(&self, exec_ids: &[ExecutionId]) -> SqliteResult<Vec<ExecutionId>> {
        crate::operator::existing_executions(&self.conn, exec_ids)
    }

    /// The child runs of `exec_ids` that this file holds, in one query.
    ///
    /// A children page reads the run of each unlisted relay row from the
    /// target file of its child. The relay can create a child after the
    /// child read of its file, as on Postgres.
    ///
    /// # Errors
    ///
    /// The errors of [`children`](Self::children).
    pub fn child_runs_by_id(
        &self,
        exec_ids: &[ExecutionId],
    ) -> SqliteResult<Vec<crate::HeldChildRun>> {
        crate::operator::child_runs_by_id(&self.conn, exec_ids)
    }

    /// The runs of `parents` that have at least one child that waits for
    /// its start in another file. Each parent shows once.
    ///
    /// # Errors
    ///
    /// The errors of [`children`](Self::children).
    pub fn parents_with_pending_child_starts(
        &self,
        parents: &[ExecutionId],
    ) -> SqliteResult<Vec<ExecutionId>> {
        crate::operator::parents_with_pending_child_starts(&self.conn, parents)
    }

    /// The runs of `parents` that have at least one child that retention
    /// demoted into a summary row. Each parent shows once.
    ///
    /// # Errors
    ///
    /// The errors of [`children`](Self::children).
    pub fn parents_with_summary_children(
        &self,
        parents: &[ExecutionId],
    ) -> SqliteResult<Vec<ExecutionId>> {
        crate::operator::parents_with_summary_children(&self.conn, parents)
    }

    /// The runs of `parents` that have at least one child.
    ///
    /// # Errors
    ///
    /// The errors of [`children`](Self::children).
    pub fn parents_with_children(&self, parents: &[ExecutionId]) -> SqliteResult<Vec<ExecutionId>> {
        crate::operator::parents_with_children(&self.conn, parents)
    }

    /// The history of `exec`, oldest first, with the append time of each
    /// event.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, and a
    /// JSON error for a row that does not parse.
    pub fn timed_history(&self, exec: ExecutionId) -> SqliteResult<Vec<crate::TimedEvent>> {
        crate::operator::timed_history(&self.conn, exec)
    }

    /// The open tasks, the unfired timers and the undelivered signals of
    /// `exec`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, and
    /// [`SqliteError::Corrupt`] for a row that does not parse.
    pub fn pending_work(&self, exec: ExecutionId) -> SqliteResult<crate::PendingWork> {
        crate::operator::pending_work(&self.conn, exec)
    }

    /// One page of the durable log lines of `exec`, in emission order.
    ///
    /// The caller checks that the run exists. A run with no line reads as an
    /// empty page.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn workflow_logs(
        &self,
        exec: ExecutionId,
        filter: &crate::LogFilter,
    ) -> SqliteResult<Vec<crate::LogLine>> {
        crate::workflow_log::load(&self.conn, exec, filter)
    }

    /// Up to `limit` stored events of `exec` after the event
    /// `after_event_id`, oldest first. `None` reads from the first event.
    ///
    /// The execution event stream reads its backfill and its live rows with
    /// it. The rows keep their codec envelopes. The caller checks that the
    /// run exists, so an unknown run reads as an empty page.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails,
    /// [`SqliteError::Json`] for a stored event that does not parse, and
    /// [`SqliteError::Corrupt`] for a stored event with no `type`.
    pub fn events_after(
        &self,
        exec: ExecutionId,
        after_event_id: Option<i64>,
        limit: u32,
    ) -> SqliteResult<Vec<crate::history_page::StreamedEventRow>> {
        crate::history_page::events_after(&self.conn, exec, after_event_id, limit)
    }

    /// Whether `exec` has the event `event_id`.
    ///
    /// The execution event stream resumes after a `Last-Event-ID` that names
    /// a stored event. It reads a cursor that names none from the start, as
    /// on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn has_event(&self, exec: ExecutionId, event_id: i64) -> SqliteResult<bool> {
        crate::history_page::has_event(&self.conn, exec, event_id)
    }

    /// Up to `limit` durable stream chunks of `exec` above `after`, in
    /// offset order. `None` reads from the first chunk.
    ///
    /// The caller checks that the run exists. A run with no chunk reads as
    /// an empty page.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn stream_chunks_after(
        &self,
        exec: ExecutionId,
        after: Option<i64>,
        limit: i64,
    ) -> SqliteResult<Vec<crate::stream_chunks::StreamChunkRow>> {
        crate::stream_chunks::load_after(&self.conn, exec, after, limit)
    }

    /// The number of real log lines of `exec`. The marker does not count.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn count_workflow_logs(&self, exec: ExecutionId) -> SqliteResult<i64> {
        crate::workflow_log::count(&self.conn, exec)
    }

    /// Whether `exec` reached its log line cap.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the query fails.
    pub fn workflow_log_truncated(&self, exec: ExecutionId) -> SqliteResult<bool> {
        crate::workflow_log::truncated(&self.conn, exec)
    }

    /// The rows that a replay of `exec` reads.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// read error.
    pub fn replay_input(&self, exec: ExecutionId) -> SqliteResult<crate::ReplayInput> {
        crate::query::ReplayInput::load_installed(&self.conn, exec)
    }

    /// As [`replay_input`](Self::replay_input), with the history as the store
    /// holds it. A codec envelope stays an envelope.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// read error.
    pub fn stored_replay_input(&self, exec: ExecutionId) -> SqliteResult<crate::ReplayInput> {
        crate::query::ReplayInput::load_stored(&self.conn, exec)
    }
}

/// See [`SqliteReader::list_executions`].
pub fn list(conn: &Connection, filter: &ExecutionFilter) -> SqliteResult<ExecutionPage> {
    let mut executions = Vec::new();
    let next = query(conn, filter, false, |row| {
        executions.push(summary(row)?);
        Ok(())
    })?;
    Ok(ExecutionPage { executions, next })
}

/// See [`SqliteReader::visit_executions`].
pub fn visit_rows(
    conn: &Connection,
    filter: &ExecutionFilter,
    mut visit: impl FnMut(ExecutionDescription),
) -> SqliteResult<Option<ListCursor>> {
    query(conn, filter, true, |row| {
        visit(description(row)?);
        Ok(())
    })
}

/// See [`SqliteReader::describe`].
pub fn describe(conn: &Connection, exec: ExecutionId) -> SqliteResult<ExecutionDescription> {
    let filter = ExecutionFilter::new().exec_id(exec.to_string()).limit(1);
    let mut found = None;
    visit_rows(conn, &filter, |row| found = Some(row))?;
    found.ok_or(SqliteError::ExecutionNotFound(exec))
}

/// The page size `filter` asks for, cut to the range 1 to [`MAX_LIST_LIMIT`].
fn page_size(filter: &ExecutionFilter) -> u32 {
    filter
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT)
}

/// Run one page of the listing query, and call `each` for each row.
///
/// The query reads one row past the page. That row is never passed on. It
/// only says that a next page exists. The payload columns are selected only
/// when `payloads` is set.
fn query(
    conn: &Connection,
    filter: &ExecutionFilter,
    payloads: bool,
    mut each: impl FnMut(&Row<'_>) -> SqliteResult<()>,
) -> SqliteResult<Option<ListCursor>> {
    let (sql, params) = build_query(&present_columns(conn)?, filter, payloads)?;
    // The text varies with the filter, but a caller repeats its filter. An
    // agent asks for its current run on each drive, for one. The cache keeps
    // the most recent texts, so a repeated filter compiles once.
    let mut statement = conn.prepare_cached(&sql)?;
    let bound: Vec<&dyn ToSql> = params.iter().map(|p| p as &dyn ToSql).collect();
    let mut rows = statement.query(bound.as_slice())?;
    let size = page_size(filter);
    let mut passed = 0_u32;
    let mut last = None;
    while let Some(row) = rows.next()? {
        if passed == size {
            return Ok(last);
        }
        last = Some(ListCursor(row.get(0)?));
        each(row)?;
        passed += 1;
    }
    Ok(None)
}

/// The optional columns that the file has.
///
/// A reader cannot migrate a file. It therefore asks the file which columns
/// exist, and selects NULL for the rest. The question is asked on each call,
/// because a runtime can migrate the file while a reader is open.
///
/// The question reads the column names of a cached statement. The table
/// function `pragma_table_info` prepares an inner `PRAGMA` on each call, so
/// it costs a compile each time. A cached statement compiles again only
/// after a schema change, and only when it steps. So the statement steps
/// once before its names are read.
pub fn present_columns(conn: &Connection) -> SqliteResult<Vec<&'static str>> {
    let mut statement = conn.prepare_cached("SELECT * FROM harvest_executions LIMIT 0")?;
    statement.query([])?.next()?;
    let names: Vec<&str> = statement.column_names().collect();
    Ok(OPTIONAL_COLUMNS
        .into_iter()
        .filter(|column| names.contains(column))
        .collect())
}

/// One bound parameter of the listing query.
pub type Param = rusqlite::types::Value;

/// The SQL and the parameters of one page.
///
/// Every value is a bound parameter. Only column names from
/// [`OPTIONAL_COLUMNS`] and fixed SQL reach the text.
///
/// The name, the state and the workflow id are compared as bytes. A `BLOB`
/// with the same letters as a `TEXT` value never compares equal to it.
/// Without the cast, a damaged row drops out of the listing.
///
/// The cast keeps the name out of the index choice, so the query walks the
/// `rowid` backwards. That is the order of the listing, so the walk stops at
/// the page size. An index on the name cannot answer `ORDER BY rowid`. A
/// lookup through it sorts every matching row in a temporary B-tree before
/// the limit applies. Measured on 20000 runs, the first page took 11.7 ms
/// through the index and 0.1 ms by the walk.
///
/// The trade goes the other way for a rare name. A name with 50 runs in 20000
/// took 2.9 ms by the walk, against 0.09 ms through the index. The walk wins
/// for a file that holds mostly one workflow, which is the embedded case.
///
/// A single state uses `idx_harvest_executions_state`. It indexes the same
/// cast, so it returns rows in `rowid` order and needs no sort either. The
/// index also spares a state filter from reading past a large `input_json` on
/// every row of the file.
fn build_query(
    present: &[&str],
    filter: &ExecutionFilter,
    payloads: bool,
) -> SqliteResult<(String, Vec<Param>)> {
    let tests: usize = filter.expressions.iter().map(FilterExpr::leaves).sum();
    if filter.states.len() > MAX_FILTER_TERMS
        || filter.search_attributes.len() > MAX_FILTER_TERMS
        || tests > MAX_FILTER_TERMS
        || filter.canary_names.len() > MAX_FILTER_TERMS
    {
        return Err(SqliteError::InvalidFilter(format!(
            "a filter holds at most {MAX_FILTER_TERMS} states, \
             {MAX_FILTER_TERMS} search attributes and {MAX_FILTER_TERMS} expression tests"
        )));
    }
    let column = |name: &str| {
        if present.contains(&name) {
            name.to_string()
        } else {
            "NULL".to_string()
        }
    };
    let mut select = vec![
        "rowid".to_string(),
        "exec_id".to_string(),
        "workflow_name".to_string(),
        column("workflow_id"),
        "state".to_string(),
        column("started_at"),
        column("closed_at"),
        column("search_attrs"),
        column("memo"),
        column("nd_blocked_at"),
        column("nd_block_reason"),
        column("nd_block_count"),
        column("queue_name"),
        column("start_source"),
        column("start_source_ref"),
    ];
    if payloads {
        select.extend(PAYLOAD_COLUMNS.map(column));
    }

    // The cursor is a bound, and not `(? IS NULL OR rowid < ?)`. The planner
    // cannot seek on an `OR`. The largest `rowid` stands in for no cursor,
    // and no insert counter reaches it. An insert counter starts at 1, so
    // zero stands in for no cursor of the oldest-first order.
    let (start, past, direction) = match filter.order {
        ListOrder::NewestFirst => (i64::MAX, "<", "DESC"),
        ListOrder::OldestFirst => (0, ">", "ASC"),
    };
    let mut params = vec![Param::Integer(filter.before.map_or(start, ListCursor::raw))];
    let mut terms = vec![format!("rowid {past} ?1")];
    identity_terms(&column, filter, &mut params, &mut terms);
    content_terms(&column, filter, &mut params, &mut terms)?;
    triage_terms(&column, filter, &mut params, &mut terms);
    progress_term(filter, &mut params, &mut terms);
    let limit = bind(
        &mut params,
        Param::Integer(i64::from(page_size(filter)) + 1),
    );
    let sql = format!(
        "SELECT {} FROM harvest_executions WHERE {} ORDER BY rowid {direction} LIMIT {limit}",
        select.join(", "),
        terms.join(" AND ")
    );
    Ok((sql, params))
}

/// Add the terms of the names, the ids and the states of `filter`.
///
/// `column` gives the name of a column, or `NULL` when the file lacks it.
fn identity_terms(
    column: &impl Fn(&str) -> String,
    filter: &ExecutionFilter,
    params: &mut Vec<Param>,
    terms: &mut Vec<String>,
) {
    if let Some(name) = &filter.workflow_name {
        let p = bind(params, Param::Text(name.clone()));
        terms.push(format!("cast(workflow_name as blob) = cast({p} as blob)"));
    }
    if filter.exclude_canaries && filter.canary_names.is_empty() {
        terms.push(NOT_A_CANARY.to_string());
    } else if filter.exclude_canaries {
        let named: Vec<String> = filter
            .canary_names
            .iter()
            .map(|name| {
                let p = bind(params, Param::Text(name.clone()));
                format!("cast({p} as blob)")
            })
            .collect();
        terms.push(format!(
            "({NOT_A_CANARY} OR cast(+workflow_name as blob) IN ({}))",
            named.join(", ")
        ));
    }
    if let Some(exec_id) = &filter.exec_id {
        // A plain compare, so the primary key answers it.
        let p = bind(params, Param::Text(exec_id.clone()));
        terms.push(format!("exec_id = {p}"));
    }
    if let Some(prefix) = &filter.exec_id_prefix {
        // The `LIKE` of SQLite ignores the case of ASCII letters, as the
        // Postgres `ILIKE` does. Both read `%`, `_` and the escape alike.
        let p = bind(params, Param::Text(format!("{}%", prefix.to_lowercase())));
        terms.push(format!("exec_id LIKE {p} ESCAPE '\\'"));
    }
    if let Some(id) = &filter.workflow_id {
        let p = bind(params, Param::Text(id.clone()));
        terms.push(format!(
            "cast({} as blob) = cast({p} as blob)",
            column("workflow_id")
        ));
    }
    if let Some(prefix) = &filter.workflow_id_prefix {
        let len = i64::try_from(prefix.len()).unwrap_or(i64::MAX);
        let n = bind(params, Param::Integer(len));
        let p = bind(params, Param::Text(prefix.clone()));
        terms.push(format!(
            "substr(cast({} as blob), 1, {n}) = cast({p} as blob)",
            column("workflow_id")
        ));
    }
    if !filter.states.is_empty() {
        let any: Vec<String> = filter
            .states
            .iter()
            .map(|state| {
                let p = bind(params, Param::Text(state.clone()));
                format!("cast({p} as blob)")
            })
            .collect();
        // One state seeks on `idx_harvest_executions_state`. Several states
        // through that index come back out of `rowid` order, and the page
        // then sorts every match. The `+` keeps several states off the index,
        // so they walk the `rowid` and stop at the page size.
        let state = if any.len() == 1 { "state" } else { "+state" };
        terms.push(format!("cast({state} as blob) IN ({})", any.join(", ")));
    }
    if filter.live_only {
        let ended: Vec<String> = autumn_harvest::erase::TERMINAL_STATES
            .iter()
            .map(|state| {
                let p = bind(params, Param::Text((*state).to_owned()));
                format!("cast({p} as blob)")
            })
            .collect();
        terms.push(format!(
            "cast(+state as blob) NOT IN ({})",
            ended.join(", ")
        ));
    }
}

/// Add the terms of the start time, the search attributes, the expressions
/// and the start source of `filter`.
///
/// `column` gives the name of a column, or `NULL` when the file lacks it.
fn content_terms(
    column: &impl Fn(&str) -> String,
    filter: &ExecutionFilter,
    params: &mut Vec<Param>,
    terms: &mut Vec<String>,
) -> SqliteResult<()> {
    let started = column("started_at");
    if let Some(at) = filter.started_after {
        let p = bind(params, Param::Integer(at.as_microsecond()));
        terms.push(format!(
            "typeof({started}) = 'integer' AND {started} >= {p}"
        ));
    }
    if let Some(at) = filter.started_before {
        let p = bind(params, Param::Integer(at.as_microsecond()));
        terms.push(format!("typeof({started}) = 'integer' AND {started} < {p}"));
    }
    let attrs = column("search_attrs");
    for (key, value) in &filter.search_attributes {
        terms.push(search_attr_term(params, &attrs, key, value)?);
    }
    for expr in &filter.expressions {
        terms.push(crate::filter_expr::expr_term(column, params, expr)?);
    }
    if let Some(source) = &filter.start_source {
        let col = column("start_source");
        let p = bind(params, Param::Text(source.clone()));
        terms.push(if source == "unknown" {
            format!("({col} IS NULL OR {col} = {p})")
        } else {
            format!("{col} = {p}")
        });
    }
    Ok(())
}

/// The term that keeps the canary runs out of a list. The prefix is the
/// literal of `CANARY_WORKFLOW_NAME_PREFIX`, as the Postgres list names it.
pub const NOT_A_CANARY: &str = "substr(workflow_name, 1, 22) <> '__harvest_canary_probe'";

/// The terms of `no_progress_since` and `min_history_events`.
///
/// The first term holds when no event of the run is recorded at or after
/// the bound. The second holds when the run has an event at the offset
/// `count - 1`. It reads at most `count` keys of the primary key of
/// `harvest_events`, and never counts the whole history.
fn progress_term(filter: &ExecutionFilter, params: &mut Vec<Param>, terms: &mut Vec<String>) {
    if let Some(since) = filter.no_progress_since {
        let p = bind(params, Param::Integer(since.as_microsecond()));
        terms.push(format!(
            "NOT EXISTS (SELECT 1 FROM harvest_events AS ev \
             WHERE ev.exec_id = harvest_executions.exec_id AND ev.recorded_at >= {p})"
        ));
    }
    if let Some(count) = filter.min_history_events.filter(|count| *count > 0) {
        let skip = i64::try_from(count - 1).unwrap_or(i64::MAX);
        let p = bind(params, Param::Integer(skip));
        terms.push(format!(
            "EXISTS (SELECT 1 FROM harvest_events AS ev \
             WHERE ev.exec_id = harvest_executions.exec_id LIMIT 1 OFFSET {p})"
        ));
    }
}

/// Add the terms of the triage tags and the legal hold of `filter`.
///
/// `column` gives the name of a column, or `NULL` when the file lacks it.
fn triage_terms(
    column: &impl Fn(&str) -> String,
    filter: &ExecutionFilter,
    params: &mut Vec<Param>,
    terms: &mut Vec<String>,
) {
    for (name, value) in [("owner", &filter.owner), ("severity", &filter.severity)] {
        if let Some(value) = value {
            let p = bind(params, Param::Text(value.clone()));
            terms.push(format!("{} = {p}", column(name)));
        }
    }
    if let Some(now) = filter.legal_hold_at {
        // The predicate of `legal_hold_active`, as the Postgres list uses.
        let p = bind(params, Param::Integer(now.as_microsecond()));
        let (set_at, until) = (column("legal_hold_set_at"), column("legal_hold_until"));
        terms.push(format!(
            "{set_at} IS NOT NULL AND ({until} IS NULL OR {until} > {p})"
        ));
    }
    if filter.sla_breached {
        terms.push(format!("{} = 1", column("sla_breached")));
    }
    if filter.nd_blocked {
        // A closed run keeps a stale marker, so the term also asks for
        // `RUNNING`, as the Postgres list does. The state compares as bytes,
        // as the state filter does.
        terms.push(format!(
            "{} IS NOT NULL AND cast(state as blob) = cast('RUNNING' as blob)",
            column("nd_blocked_at")
        ));
    }
}

/// The term that matches rows whose search attribute `key` equals `value`.
///
/// `json_each` raises on text that is not JSON, and that would fail the whole
/// page. The guard gives such a row no attributes.
pub fn search_attr_term(
    params: &mut Vec<Param>,
    attrs: &str,
    key: &str,
    value: &Value,
) -> SqliteResult<String> {
    let test = search_attr_value_test(params, key, value)?;
    Ok(crate::filter_expr::attr_term(
        params,
        attrs,
        key,
        Some(&test),
    ))
}

/// The test on the `type` and the `atom` of a `json_each` row that holds
/// when the value equals `value`.
pub fn search_attr_value_test(
    params: &mut Vec<Param>,
    key: &str,
    value: &Value,
) -> SqliteResult<String> {
    let scalar = FilterValue::from_json(value).ok_or_else(|| {
        SqliteError::InvalidSearchAttribute(format!(
            "the filter on `{key}` must be a JSON string, number, boolean or null"
        ))
    })?;
    crate::filter_expr::scalar_in_test(params, key, &[scalar])
}

/// Push `value` and return its placeholder.
pub fn bind(params: &mut Vec<Param>, value: Param) -> String {
    params.push(value);
    format!("?{}", params.len())
}

/// Read one listed row. The column order is the one [`build_query`] selects.
fn summary(row: &Row<'_>) -> SqliteResult<ExecutionSummary> {
    Ok(ExecutionSummary {
        cursor: ListCursor(row.get(0)?),
        exec_id: text(row.get_ref(1)?),
        workflow_name: text(row.get_ref(2)?),
        workflow_id: text(row.get_ref(3)?),
        state: text(row.get_ref(4)?),
        started_at: time(row.get_ref(5)?),
        closed_at: time(row.get_ref(6)?),
        search_attributes: match json(row.get_ref(7)?) {
            Stored::Value(Value::Object(map)) => Stored::Value(map),
            Stored::Value(_) | Stored::Unreadable => Stored::Unreadable,
            Stored::Null => Stored::Null,
        },
        memo: json(row.get_ref(8)?),
        nd_blocked_at: time(row.get_ref(9)?),
        nd_block_reason: text(row.get_ref(10)?),
        nd_block_count: integer(row.get_ref(11)?),
        queue_name: text(row.get_ref(12)?),
        start_source: text(row.get_ref(13)?),
        start_source_ref: text(row.get_ref(14)?),
    })
}

/// Read one visited row, with its payloads.
fn description(row: &Row<'_>) -> SqliteResult<ExecutionDescription> {
    let summary = summary(row)?;
    Ok(ExecutionDescription {
        start_source: summary.start_source.clone(),
        start_source_ref: summary.start_source_ref.clone(),
        summary,
        input_json: text(row.get_ref(15)?),
        output_json: text(row.get_ref(16)?),
        error: text(row.get_ref(17)?),
        owner: text(row.get_ref(18)?),
        severity: text(row.get_ref(19)?),
        triage_note: text(row.get_ref(20)?),
        legal_hold_set_at: time(row.get_ref(21)?),
        legal_hold_until: time(row.get_ref(22)?),
        legal_hold_reason: text(row.get_ref(23)?),
        legal_hold_actor: text(row.get_ref(24)?),
        sla_ms: integer(row.get_ref(25)?),
        sla_deadline_at: millis_time(row.get_ref(26)?),
        sla_breached: match integer(row.get_ref(27)?) {
            Stored::Value(flag) => Stored::Value(flag != 0),
            Stored::Null => Stored::Null,
            Stored::Unreadable => Stored::Unreadable,
        },
        sla_breached_at: time(row.get_ref(28)?),
        tenant: text(row.get_ref(29)?),
        assigned_build_id: text(row.get_ref(30)?),
    })
}

/// An integer field.
const fn integer(value: ValueRef<'_>) -> Stored<i64> {
    match value {
        ValueRef::Null => Stored::Null,
        ValueRef::Integer(int) => Stored::Value(int),
        ValueRef::Real(_) | ValueRef::Text(_) | ValueRef::Blob(_) => Stored::Unreadable,
    }
}

/// An epoch-millisecond field.
fn millis_time(value: ValueRef<'_>) -> Stored<Timestamp> {
    match value {
        ValueRef::Null => Stored::Null,
        ValueRef::Integer(ms) => Stored::Value(autumn_harvest::time::from_millisecond_clamped(ms)),
        ValueRef::Real(_) | ValueRef::Text(_) | ValueRef::Blob(_) => Stored::Unreadable,
    }
}

/// A text field. A value of another class, or bytes that are not UTF-8, is
/// unreadable. The engine reads these columns as `String`, so it would refuse
/// the same value.
fn text(value: ValueRef<'_>) -> Stored<String> {
    match value {
        ValueRef::Null => Stored::Null,
        ValueRef::Text(bytes) => std::str::from_utf8(bytes)
            .map_or(Stored::Unreadable, |text| Stored::Value(text.to_string())),
        ValueRef::Integer(_) | ValueRef::Real(_) | ValueRef::Blob(_) => Stored::Unreadable,
    }
}

/// An epoch-microsecond field.
fn time(value: ValueRef<'_>) -> Stored<Timestamp> {
    match value {
        ValueRef::Null => Stored::Null,
        ValueRef::Integer(us) => Stored::Value(autumn_harvest::time::from_microsecond_clamped(us)),
        ValueRef::Real(_) | ValueRef::Text(_) | ValueRef::Blob(_) => Stored::Unreadable,
    }
}

/// A JSON text field.
fn json(value: ValueRef<'_>) -> Stored<Value> {
    match value {
        ValueRef::Null => Stored::Null,
        ValueRef::Text(bytes) => {
            serde_json::from_slice(bytes).map_or(Stored::Unreadable, Stored::Value)
        }
        ValueRef::Integer(_) | ValueRef::Real(_) | ValueRef::Blob(_) => Stored::Unreadable,
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use super::{ExecutionFilter, ListOrder, build_query, present_columns};
    use crate::schema::SCHEMA;

    /// The page query seeks on the cursor and never sorts in a temporary
    /// B-tree. A sort would read every matching row before the limit.
    #[test]
    fn the_page_query_walks_the_rowid_without_a_sort() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let filter = ExecutionFilter::new()
            .workflow_name("wf")
            .state("RUNNING")
            .workflow_id_prefix("order-")
            .started_after(jiff::Timestamp::now())
            .search_attribute("stage", serde_json::json!("done"))
            .owner("alice")
            .severity("sev1")
            .legal_hold_at(jiff::Timestamp::now())
            .exec_id_prefix("0a1b")
            .nd_blocked();
        let oldest_first = filter.clone().order(ListOrder::OldestFirst);
        let sized = filter.clone().min_history_events(3).live_only();
        let live = ExecutionFilter::new().min_history_events(3).live_only();
        for (filter, payloads) in [
            (&filter, false),
            (&filter, true),
            (&oldest_first, true),
            (&sized, false),
            (&live, false),
        ] {
            let (sql, params) =
                build_query(&present_columns(&conn).unwrap(), filter, payloads).unwrap();
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let bound: Vec<&dyn rusqlite::ToSql> =
                params.iter().map(|p| p as &dyn rusqlite::ToSql).collect();
            let plan: Vec<String> = statement
                .query_map(bound.as_slice(), |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            let plan = plan.join("\n");
            assert!(!plan.contains("TEMP B-TREE"), "{plan}");
            let seek = match filter.order {
                ListOrder::NewestFirst => "rowid<?",
                ListOrder::OldestFirst => "rowid>?",
            };
            assert!(plan.contains(seek), "{plan}");
            // The size bound seeks on the primary key of the events.
            assert!(!plan.contains("SCAN harvest_events"), "{plan}");
            assert!(!plan.contains("SCAN ev"), "{plan}");
        }
    }

    /// One state seeks on `idx_harvest_executions_state`, so a startup read
    /// of the RUNNING rows does not read every row of the file. Several
    /// states walk the `rowid`. No plan sorts.
    #[test]
    fn a_state_filter_seeks_on_the_state_index() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        for filter in [
            ExecutionFilter::new().state("RUNNING"),
            ExecutionFilter::new().workflow_name("wf").state("RUNNING"),
            ExecutionFilter::new().state("RUNNING").state("FAILED"),
        ] {
            let (sql, params) =
                build_query(&present_columns(&conn).unwrap(), &filter, true).unwrap();
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let bound: Vec<&dyn rusqlite::ToSql> =
                params.iter().map(|p| p as &dyn rusqlite::ToSql).collect();
            let plan: Vec<String> = statement
                .query_map(bound.as_slice(), |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            let plan = plan.join("\n");
            assert!(!plan.contains("TEMP B-TREE"), "{plan}");
            let indexed = filter.states.len() == 1;
            assert_eq!(
                plan.contains("idx_harvest_executions_state"),
                indexed,
                "{plan}"
            );
        }
    }
}
