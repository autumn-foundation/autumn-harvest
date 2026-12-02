//! Limits, filters, cursors and export bodies of the workflow list routes.

use super::workflow_detail::{ExternalHandoffShardCoverage, StalledWorkflowRow};
use crate::shard_fanout::{FanoutStatus, UnavailableShard};
use crate::visibility_query::JsonText;
use autumn_harvest::history_export::{HistoryExportDocument, HistoryPayloadPolicy};
use autumn_harvest::types::ExecutionId;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Workflow execution states that the management API recognises in `state=`
/// filters. Anything outside this list is rejected with `400 Bad Request`.
pub const KNOWN_WORKFLOW_STATES: &[&str] = &[
    "RUNNING",
    "PAUSED",
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMED_OUT",
    "CONTINUED_AS_NEW",
    "TERMINATED",
    // Issue #964. `GET /workflows` returns both, so both must be filterable.
    // Otherwise an operator sees a state in a listing but cannot filter on it.
    "MIGRATING",
    "MIGRATED",
];

pub const DEFAULT_WORKFLOW_LIMIT: i64 = 50;
pub const MAX_WORKFLOW_LIMIT: i64 = 200;
pub const DEFAULT_WORKFLOW_CHILDREN_LIMIT: usize = 50;
pub const MAX_WORKFLOW_CHILDREN_LIMIT: usize = 500;
pub const MAX_WORKFLOW_CHILDREN_DEPTH: u8 = 5;
pub(super) const DEFAULT_EXTERNAL_HANDOFF_LIMIT: i64 = 100;
pub(super) const MAX_EXTERNAL_HANDOFF_LIMIT: i64 = 500;
pub(super) const DEFAULT_HISTORY_BATCH_EXPORT_LIMIT: usize = 100;
pub(super) const MAX_HISTORY_BATCH_EXPORT_LIMIT: usize = 1_000;

/// Sort direction for `GET /workflows` (issue #498).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WorkflowSortOrder {
    #[default]
    Desc,
    Asc,
}

/// Numeric comparison operator for a search-attribute predicate (issue #506).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Gt,
    Gte,
    Lt,
    Lte,
}

/// A typed comparison/set predicate over a single top-level search-attribute key
/// (issue #506). Parsed from a `search_attr_filter=key:op:value` query param.
#[derive(Debug, Clone)]
pub enum SearchAttrPredicate {
    /// `key:eq:value` — typed equality (numeric/bool/string coercion).
    Eq { key: String, value: JsonText },
    /// `key:ne:value` — key present and typed value differs.
    Ne { key: String, value: JsonText },
    /// `key:{gt,gte,lt,lte}:value` — numeric comparison. `value` is the
    /// validated, trimmed numeric *text*, not an f64. SQL binds it and casts
    /// it `::numeric`. So the comparison stays exact for integers beyond the
    /// 2^53 mantissa of f64 (issue #506).
    Cmp {
        key: String,
        op: CmpOp,
        value: String,
    },
    /// `key:in:v1,v2,…` — membership in a typed set.
    In { key: String, values: Vec<JsonText> },
    /// `key:exists` — key is present with any value.
    Exists { key: String },
}

/// Decoded keyset cursor for `GET /workflows` (issue #498).
#[derive(Debug, Clone)]
pub struct WorkflowListCursor {
    pub(crate) created_at: jiff::Timestamp,
    pub(crate) exec_id: uuid::Uuid,
}

/// Response envelope returned when any pagination param is present (issue #498).
#[derive(Debug, Serialize)]
pub struct WorkflowListPage {
    pub workflows: Vec<StalledWorkflowRow>,
    pub next_cursor: Option<String>,
    /// Cross-shard completeness of this page (issue #756). Additive: always
    /// present on the paginated object shape, `complete` on the happy path.
    pub status: FanoutStatus,
    /// Shards that could not be queried, named with a reason (issue #756).
    /// Empty on the happy path.
    pub unavailable_shards: Vec<UnavailableShard>,
}

// Each bool is an independent opt-in query flag (`?sla_breached=true`, ...).
// Enums or a state machine would obscure the 1:1 query-param mapping.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Default, Clone)]
pub struct WorkflowFilters {
    pub(crate) limit: i64,
    pub(crate) states: Vec<String>,
    pub(crate) workflow_name: Option<String>,
    pub(crate) search_attrs: Vec<Value>,
    /// Typed comparison/set predicates over search attributes (issue #506).
    /// Combined with `AND` against each other and against the legacy
    /// `search_attrs` containment predicates above.
    pub(crate) search_attr_predicates: Vec<SearchAttrPredicate>,
    /// Parsed `filter` expressions (issue #1982). Each one joins the query
    /// with `AND`.
    pub(crate) filter: Vec<crate::visibility_query::Expr>,
    pub(crate) started_after: Option<jiff::Timestamp>,
    pub(crate) started_before: Option<jiff::Timestamp>,
    /// Prefix match on the execution UUID cast to text (e.g. "abc123").
    pub(crate) exec_id_prefix: Option<String>,
    pub(crate) owner: Option<String>,
    pub(crate) severity: Option<String>,
    pub(crate) failure_cause: Option<String>,
    /// Only return executions with no event progress for this many minutes (issue #486).
    pub(crate) no_progress_minutes: Option<i64>,
    /// When true, include executions whose sole pending work is a future-dated
    /// durable timer (correctly sleeping). Default false = exclude sleepers.
    pub(crate) include_sleeping: bool,
    /// When true, return only executions whose soft SLA has been breached (#487).
    pub(crate) sla_breached: bool,
    /// When true, return only RUNNING executions currently blocked on replay
    /// non-determinism (issue #603).
    pub(crate) nd_blocked: bool,
    /// When true, return only executions currently under an active legal hold
    /// (issue #747).
    pub(crate) legal_hold: bool,
    /// Only return executions with the given `start_source` provenance (issue #740).
    /// A validated bounded `snake_case` string (a known `StartSource` variant or
    /// the literal `"unknown"`, which matches NULL / pre-upgrade rows via `IS NULL`).
    pub(crate) start_source: Option<String>,
    /// Only return executions with at least this many recorded events (issue #493).
    /// General-purpose: composes freely with `state=`/`order=`/pagination and
    /// sorts in the caller's chosen order. Distinct from `history_bloat_min_events`
    /// below (issue #704). The two must never share a query-parameter name.
    /// Otherwise `state=COMPLETED&min_history_events=N`, or pagination, would
    /// silently return the wrong results.
    pub(crate) min_history_events: Option<u64>,
    /// Early-warning discovery for workflow history bloat (issue #704, AC1).
    /// A dedicated, non-composable path returns only live executions with at
    /// least this many recorded events, largest history first. It is SEPARATE
    /// from `min_history_events` above. Its doc comment tells why.
    pub(crate) history_bloat_min_events: Option<u64>,
    /// Sort direction (issue #498). Default: `Desc`.
    pub(crate) order: WorkflowSortOrder,
    /// Keyset cursor decoded from the `cursor` query param (issue #498).
    pub(crate) cursor: Option<WorkflowListCursor>,
    /// True when any pagination param (`cursor`, `page_size`, `order`) is
    /// present; drives the opt-in response envelope (issue #498).
    pub(crate) paginated: bool,
}

impl WorkflowFilters {
    pub(crate) const fn with_limit(mut self, limit: i64) -> Self {
        self.limit = limit;
        self
    }
}

#[derive(Debug, Clone)]
pub struct HistoryExportQuery {
    pub(crate) payload_policy: HistoryPayloadPolicy,
    pub(crate) max_bytes: usize,
}

#[derive(Debug, Clone)]
pub(super) struct HistoryBatchExportQuery {
    pub(super) payload_policy: HistoryPayloadPolicy,
    pub(super) max_bytes: usize,
    pub(super) workflow_name: Option<String>,
    pub(super) states: Vec<String>,
    pub(super) updated_after: Option<jiff::Timestamp>,
    pub(super) updated_before: Option<jiff::Timestamp>,
    pub(super) shard_id: Option<i32>,
    pub(super) limit: usize,
}

#[derive(Debug, Serialize)]
pub(super) struct HistoryBatchExportResponse {
    pub(super) status: String,
    pub(super) observed_at: jiff::Timestamp,
    pub(super) payload_policy: HistoryPayloadPolicy,
    pub(super) filters: HistoryBatchExportFiltersResponse,
    pub(super) exports: Vec<HistoryExportDocument>,
    pub(super) failures: Vec<HistoryExportFailure>,
    pub(super) shard_coverage: ExternalHandoffShardCoverage,
}

/// Parsed `GET /admin/history/export-sample` query (issue #798).
#[derive(Debug, Clone)]
pub(super) struct HistorySampleExportQuery {
    pub(super) payload_policy: HistoryPayloadPolicy,
    pub(super) max_bytes: usize,
    pub(super) workflow_name: Option<String>,
    /// Already normalized to a non-terminal set by
    /// [`autumn_harvest::replay_sample::normalize_sample_states`].
    pub(super) states: Vec<String>,
    pub(super) per_workflow: usize,
    pub(super) order: autumn_harvest::replay_sample::SampleOrder,
    pub(super) shard_id: Option<i32>,
}

#[derive(Debug, Serialize)]
pub(super) struct HistorySampleExportResponse {
    pub(super) status: String,
    pub(super) observed_at: jiff::Timestamp,
    pub(super) payload_policy: HistoryPayloadPolicy,
    pub(super) filters: HistorySampleExportFiltersResponse,
    /// The portable coverage record written verbatim into the bundle as
    /// `harvest-sample-manifest.json` (issue #798, AC2).
    pub(super) manifest: autumn_harvest::replay_sample::SampleManifest,
    pub(super) exports: Vec<HistoryExportDocument>,
    pub(super) failures: Vec<HistoryExportFailure>,
    pub(super) shard_coverage: ExternalHandoffShardCoverage,
}

#[derive(Debug, Serialize)]
pub(super) struct HistorySampleExportFiltersResponse {
    pub(super) workflow_name: Option<String>,
    pub(super) states: Vec<String>,
    /// The **effective** (clamped) per-type cap, so an over-large request is
    /// visibly bounded rather than silently honoured.
    pub(super) per_workflow: usize,
    pub(super) order: &'static str,
    pub(super) shard_id: Option<i32>,
    pub(super) max_bytes: usize,
}

#[derive(Debug, Serialize)]
pub(super) struct HistoryBatchExportFiltersResponse {
    pub(super) workflow_name: Option<String>,
    pub(super) states: Vec<String>,
    pub(super) updated_after: Option<jiff::Timestamp>,
    pub(super) updated_before: Option<jiff::Timestamp>,
    pub(super) shard_id: Option<i32>,
    pub(super) limit: usize,
    pub(super) max_bytes: usize,
}

#[derive(Debug, Serialize)]
pub(super) struct HistoryExportFailure {
    pub(super) execution_id: Option<String>,
    pub(super) shard_id: i32,
    pub(super) reason: String,
    pub(super) actual_bytes: Option<usize>,
    pub(super) max_bytes: Option<usize>,
}

#[derive(Debug, Clone, diesel::QueryableByName)]
pub(super) struct HistoryExportCandidate {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    pub(super) id: uuid::Uuid,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub(super) workflow_name: String,
    // Issue #698: the business `workflow_id`, carried into the batch export
    // document so `harvest-replay` / `replay_from_json` reports the real
    // `ctx.info().workflow_id` (parity with the single-execution export). The
    // column lives in no `WorkflowEvent`.
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub(super) workflow_id: String,
    #[diesel(sql_type = diesel::sql_types::Int4)]
    pub(super) shard_id: i32,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub(super) state: String,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::SqlTimestamp)]
    pub(super) last_history_event_at: jiff::Timestamp,
    // Issue #772: the per-execution replay deadline budget. The batch export
    // carries it, so `harvest-replay` / `replay_from_json` threads the
    // continue-as-new deadline, as the single-execution export does.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Interval>)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::NullablePgDuration)]
    pub(super) execution_timeout: Option<jiff::SignedDuration>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::NullableTimestamp)]
    pub(super) deadline_at: Option<jiff::Timestamp>,
    // Issue #698: the spawning parent's execution id. The batch export carries
    // it, so `harvest-replay` / `replay_from_json` gives the replayed
    // `WorkflowContext` its spawner, as the single-execution export does.
    // `parent_id` lives in no `WorkflowEvent`.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Uuid>)]
    pub(super) parent_id: Option<uuid::Uuid>,
    // Issue #798: the per-execution `context_headers`, carried into the export
    // document so a header-branching workflow replays against the SAME ambient
    // headers the live run saw. Headers live in no `WorkflowEvent`. Without
    // this, a replayed run sees an empty map. A workflow that branches on
    // `ctx.header(..)`, or puts one in an activity input, then reports a FALSE
    // divergence. Parity with the single-execution export and the DB canary.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
    pub(super) context_headers: Option<serde_json::Value>,
    // Issue #798: the execution's task queue. The export document carries it,
    // so a workflow that branches on `ctx.queue_name()` replays on its real
    // queue. The live worker sets it from the claimed task row, so it lives in
    // no `WorkflowEvent`, as with `context_headers` above.
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub(super) queue_name: String,
    // Issue #2082: the run's start source and predecessor, carried into the
    // export document so a replay takes the same branch as the live run.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub(super) start_source: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Uuid>)]
    pub(super) continued_from_exec_id: Option<uuid::Uuid>,
}

/// One in-flight execution selected by the stratified sample query (issue #798).
///
/// Deliberately *not* the batch-export candidate. The sample query omits the
/// `harvest_events` join of `HISTORY_EXPORT_CANDIDATES_SQL`. That join computes
/// `last_history_event_at`, a per-execution `MAX()` over the whole event log.
/// Without it, the sample stays cheap on a large in-flight fleet. It carries
/// `started_at`, the stratification key, and `in_flight_total`. That is the
/// per-shard population of this workflow type, for AC2 coverage.
#[derive(Debug, Clone, diesel::QueryableByName)]
pub(super) struct HistorySampleCandidate {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    pub(super) id: uuid::Uuid,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub(super) workflow_name: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub(super) workflow_id: String,
    #[diesel(sql_type = diesel::sql_types::Int4)]
    pub(super) shard_id: i32,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub(super) state: String,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::SqlTimestamp)]
    pub(super) started_at: jiff::Timestamp,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Interval>)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::NullablePgDuration)]
    pub(super) execution_timeout: Option<jiff::SignedDuration>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::NullableTimestamp)]
    pub(super) deadline_at: Option<jiff::Timestamp>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Uuid>)]
    pub(super) parent_id: Option<uuid::Uuid>,
    // Issue #798: the per-execution `context_headers`, carried into the export
    // document so a header-branching workflow replays against the SAME ambient
    // headers the live run saw. Headers live in no `WorkflowEvent`. Without
    // this, a replayed run sees an empty map. A workflow that branches on
    // `ctx.header(..)`, or puts one in an activity input, then reports a FALSE
    // divergence. Parity with the single-execution export and the DB canary.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
    pub(super) context_headers: Option<serde_json::Value>,
    // Issue #798: the execution's task queue. As with `context_headers`, it
    // lives in no `WorkflowEvent`. Without it, a workflow that branches on
    // `ctx.queue_name()` replays under "", and the gate reports a FALSE
    // divergence.
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub(super) queue_name: String,
    // Issue #2082: the run's start source and predecessor, carried into the
    // export document so a replay takes the same branch as the live run.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub(super) start_source: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Uuid>)]
    pub(super) continued_from_exec_id: Option<uuid::Uuid>,
    /// `COUNT(*) OVER (PARTITION BY workflow_name)` — the in-flight population
    /// of this workflow type **on this shard**. Summed across shards to give
    /// the AC2 coverage denominator.
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    pub(super) in_flight_total: i64,
}

impl HistorySampleCandidate {
    /// Reuse the whole batch-export pipeline (payload policy, #608 decoding,
    /// `max_bytes`, failure reporting) rather than forking it.
    ///
    /// `last_history_event_at` is only a sort and filter key in the batch
    /// export. The export document never carries it. So `started_at` fills it
    /// at no cost, and one export path remains.
    pub(super) fn into_export_candidate(self) -> HistoryExportCandidate {
        HistoryExportCandidate {
            id: self.id,
            workflow_name: self.workflow_name,
            workflow_id: self.workflow_id,
            shard_id: self.shard_id,
            state: self.state,
            last_history_event_at: self.started_at,
            execution_timeout: self.execution_timeout,
            deadline_at: self.deadline_at,
            parent_id: self.parent_id,
            // Issue #798: the ambient headers the live run saw. Without these a
            // header-branching workflow replays against an empty map and the
            // gate reports a divergence the candidate build did not cause.
            context_headers: self.context_headers,
            // Issue #798: likewise the queue the live run was claimed on.
            queue_name: self.queue_name,
            start_source: self.start_source,
            continued_from_exec_id: self.continued_from_exec_id,
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct HistoryBatchExportWork {
    pub(super) candidates: Vec<HistoryExportCandidate>,
    pub(super) exports: Vec<HistoryExportDocument>,
    pub(super) failures: Vec<HistoryExportFailure>,
    pub(super) inspected_shards: Vec<i32>,
    pub(super) matched_shards: Vec<i32>,
    pub(super) unavailable_shards: Vec<UnavailableShard>,
    pub(super) saw_requested_shard: bool,
}

impl HistoryBatchExportWork {
    pub(super) fn note_unavailable(&mut self, shard_id: i32, reason: String) {
        self.unavailable_shards
            .push(UnavailableShard { shard_id, reason });
    }

    /// Record a candidate that discovery already **selected** but the export
    /// could not produce a document for because its shard became unreachable
    /// in between.
    ///
    /// Deliberately records *both* signals, because they answer different
    /// questions and only one of them is load-bearing for the replay gate:
    /// - `unavailable_shards` — "this shard is unhealthy", which flips the
    ///   response `status` to `partial`. The #798 gate honours that only under
    ///   the opt-in `require_complete_coverage`.
    /// - `failures` — "the bundle is missing a row it was meant to hold". The
    ///   manifest shows it as `export_failures > 0`, and the gate blocks on it
    ///   *unconditionally* (exit 2).
    ///
    /// With only the first, a bundle with one survivor exits 0 and silently
    /// drops selected candidates. That presents a biased subset as a clean
    /// gate, the worst outcome this feature can produce. Every other
    /// `note_unavailable` call site fails *before* selection. So only this
    /// place owes both.
    pub(super) fn note_dropped_candidate(
        &mut self,
        shard_id: i32,
        exec_id: &ExecutionId,
        reason: &str,
    ) {
        self.note_unavailable(shard_id, reason.to_string());
        self.failures.push(HistoryExportFailure {
            execution_id: Some(exec_id.to_string()),
            shard_id,
            reason: format!("shard connection unavailable after selection: {reason}"),
            actual_bytes: None,
            max_bytes: None,
        });
    }

    pub(super) fn normalize_coverage(&mut self) {
        self.inspected_shards.sort_unstable();
        self.inspected_shards.dedup();
        self.matched_shards.sort_unstable();
        self.matched_shards.dedup();
        self.unavailable_shards.sort_by_key(|shard| shard.shard_id);
    }

    pub(super) fn status(&self) -> String {
        if self.unavailable_shards.is_empty() && self.failures.is_empty() {
            "complete"
        } else {
            "partial"
        }
        .to_string()
    }
}

#[derive(Debug, Clone)]
pub struct WorkflowChildrenFilters {
    pub(crate) limit: usize,
    pub(crate) statuses: Vec<String>,
    pub(crate) workflow_name: Option<String>,
    pub(crate) cursor: Option<WorkflowChildrenCursor>,
    pub(crate) max_depth: u8,
}

impl Default for WorkflowChildrenFilters {
    fn default() -> Self {
        Self {
            limit: DEFAULT_WORKFLOW_CHILDREN_LIMIT,
            statuses: Vec::new(),
            workflow_name: None,
            cursor: None,
            max_depth: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WorkflowChildrenCursor {
    pub(crate) started_at: jiff::Timestamp,
    pub(crate) exec_id: uuid::Uuid,
}

#[derive(Debug, Serialize)]
pub struct WorkflowChildrenResponse {
    pub(crate) items: Vec<WorkflowChildResponse>,
    pub(crate) next_cursor: Option<String>,
    /// Cross-shard completeness of this page (issue #756 contract, extended to
    /// this endpoint by issue #956).
    ///
    /// `GET /workflows/{id}/children` has always fanned out across every shard.
    /// The traversal follows `parent_id` across the whole fleet, so a child can
    /// live anywhere. But it propagated a pool error with `?`, so one
    /// unreachable shard turned the whole call into a `500`. Cross-shard
    /// children make that failure routine. So the endpoint now degrades. It
    /// returns the children it could see and names the shards it could not,
    /// like `GET /workflows/{id}/tree` and the other #756 endpoints.
    ///
    /// Additive: always present, `complete` on the happy path.
    pub(crate) status: FanoutStatus,
    /// Shards that could not be queried, named with a reason. Empty when
    /// `status` is `complete`.
    pub(crate) unavailable_shards: Vec<UnavailableShard>,
}

#[derive(Debug, Serialize)]
pub struct WorkflowChildResponse {
    pub(crate) exec_id: String,
    pub(crate) workflow_name: String,
    pub(crate) status: String,
    pub(crate) started_at: jiff::Timestamp,
    pub(crate) completed_at: Option<jiff::Timestamp>,
    pub(crate) error_summary: Option<String>,
    pub(crate) shard_id: i32,
    pub(crate) depth: u8,
}

#[derive(Debug, Deserialize)]
pub(super) struct DeadLetterListQuery {
    pub(super) limit: Option<i64>,
    pub(super) owner: Option<String>,
}
