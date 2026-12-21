//! History export and history sample loads.

use std::collections::BTreeMap;

use super::db_access::acquire_conn;
use super::errors::map_error;
use super::list_filters::{
    HistoryBatchExportQuery, HistoryExportCandidate, HistorySampleCandidate,
    HistorySampleExportQuery, HistorySampleExportResponse,
};
use super::state::HarvestApiState;
use crate::history_bundle::{
    self, CandidateHistory, ExportCandidate, HistoryBatchExportResponse, HistoryBundleSource,
    NO_POOL_REASON, SampleCandidate, VANISHED_REASON,
};
use crate::state::HarvestDbPool;
use autumn_harvest::error::{HarvestResult, database_error};
use autumn_harvest::history_export::HistoryExportRun;
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::store;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::DbPool;
use autumn_web::error::AutumnError;
use diesel::{OptionalExtension, QueryDsl};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;

/// The export fields of `execution`, for the single export.
///
/// The batch export reads the same fields from its candidate rows.
pub(super) fn execution_export_run(execution: &WorkflowExecution) -> HistoryExportRun {
    HistoryExportRun {
        workflow_name: execution.workflow_name.clone(),
        // Carry the business `workflow_id`, so an exported history round-trips
        // `ctx.info().workflow_id` into the JSON / `harvest-replay` replay path. Like
        // `parent_execution_id`, the column lives in no `WorkflowEvent`.
        workflow_id: Some(execution.workflow_id.clone()),
        // Carry the execution's task queue. A workflow that branches on `ctx.queue_name()` then
        // replays against the queue it ran on, not "". The live worker sets it from the task
        // row, so it lives in no `WorkflowEvent`.
        queue_name: Some(execution.queue_name.clone()),
        execution_id: ExecutionId::from_uuid(execution.id),
        shard_id: execution.shard_id,
        state: execution.state.clone(),
        context_headers: execution.context_headers.clone(),
        // Carry the deadline-aware replay metadata so an exported history round-trips the
        // continue-as-new budget into the JSON / `harvest-replay` replay path.
        execution_timeout: execution.execution_timeout,
        deadline_at: execution.deadline_at,
        // Carry the spawning parent's execution id, so an exported child history round-trips
        // its parent into the JSON / `harvest-replay` replay path. Like `execution_timeout` and
        // `deadline_at`, `parent_id` lives in no `WorkflowEvent`. `None` for a top-level run.
        parent_execution_id: execution.parent_id.map(ExecutionId::from_uuid),
        // Carry the row's start source and predecessor.
        start_provenance: Some(autumn_harvest::types::StartProvenance::from_row(
            execution.start_source.as_deref(),
            execution.continued_from_exec_id,
        )),
    }
}

/// The candidate reads and history loads of the Postgres shards.
///
/// `shards` are the shards to inspect, and `pools` their pools. A shard
/// with no pool is unavailable. A load reads the shard of its candidate from
/// `pool`.
struct PgHistorySource<'a> {
    pool: &'a HarvestDbPool,
    pools: BTreeMap<i32, DbPool>,
    shards: Vec<i32>,
}

impl HistoryBundleSource for PgHistorySource<'_> {
    fn shards(&self) -> Vec<i32> {
        self.shards.clone()
    }

    async fn candidates(
        &self,
        shard_id: i32,
        query: &HistoryBatchExportQuery,
    ) -> Result<Vec<ExportCandidate>, String> {
        // A router-known shard this process has no pool for is unavailable,
        // not absent. Reported rather than skipped so the status can never
        // read `complete` over a shard that was never queried.
        let shard_pool = self
            .pools
            .get(&shard_id)
            .ok_or_else(|| NO_POOL_REASON.to_string())?;
        let mut conn = acquire_conn(shard_pool)
            .await
            .map_err(|error| error.to_string())?;
        let rows = load_history_export_candidates(&mut conn, query, shard_id)
            .await
            .map_err(|error| error.to_string())?;
        Ok(rows.into_iter().map(ExportCandidate::from).collect())
    }

    async fn load(&self, candidate: &ExportCandidate) -> CandidateHistory {
        let exec_id = candidate.run.execution_id;
        let shard = ShardId::new(candidate.run.shard_id);
        let mut conn = match acquire_conn(self.pool.pool_for(shard)).await {
            Ok(conn) => conn,
            // This candidate was already *selected*, so an unhealthy-shard note
            // alone would leave `export_failures = 0` and let a bundle holding a
            // silently biased subset exit 0.
            Err(error) => return CandidateHistory::Dropped(error.to_string()),
        };
        // Raw (codec-untransformed) load, mirroring the single-execution export handler. The batch
        // export applies the same downstream payload policy. So an encrypted history must not fail
        // the whole entry with `UnknownPayloadCodec` before that policy runs.
        let history = match store::load_history_undecoded(&mut conn, exec_id).await {
            Ok(history) => history,
            Err(error) => return CandidateHistory::Failed(error.to_string()),
        };
        // Read *after* the history (see `reload_execution_deadline`). A newer
        // history paired with the discovery-time deadline makes the gate falsely
        // red. Reading last flips the residual race the safe way.
        match reload_execution_deadline(&mut conn, exec_id).await {
            Ok(Some((execution_timeout, deadline_at))) => CandidateHistory::Loaded {
                events: history.events,
                execution_timeout,
                deadline_at,
            },
            // The row vanished between the two reads. Retention collected the
            // execution *and* its events in one transaction, so the history in
            // hand describes something that no longer exists. Fail the candidate
            // rather than ship a fixture for it. `export_failures` then blocks the
            // gate at rung 2, instead of letting a silently biased bundle exit 0.
            Ok(None) => CandidateHistory::Dropped(VANISHED_REASON.to_string()),
            // Same treatment as the history-load error immediately above: a selected candidate that
            // cannot be exported soundly is a failure, not a silent omission.
            Err(error) => {
                CandidateHistory::Failed(format!("failed to refresh execution deadline: {error}"))
            }
        }
    }

    async fn sample_candidates(
        &self,
        shard_id: i32,
        query: &HistorySampleExportQuery,
    ) -> Result<Vec<SampleCandidate>, String> {
        // A router-known shard this process has no pool for is unavailable, not
        // absent. Reported rather than skipped so the status can never read
        // `complete` over a shard that was never queried.
        let shard_pool = self
            .pools
            .get(&shard_id)
            .ok_or_else(|| NO_POOL_REASON.to_string())?;
        let mut conn = acquire_conn(shard_pool)
            .await
            .map_err(|error| error.to_string())?;
        let rows = load_history_sample_candidates(&mut conn, query, shard_id)
            .await
            .map_err(|error| error.to_string())?;
        Ok(rows.into_iter().map(SampleCandidate::from).collect())
    }
}

/// Run the batch export over every shard the deployment is **expected** to
/// have, not merely every shard this process holds a pool for.
///
/// The set is `shard_fanout::expected_shards`: the pools and the shards the
/// router knows. During a shard-add rollout the router knows a shard before
/// this process has its pool. That shard then reads as unavailable, and the
/// status reads `partial`, as on the sample export.
pub(super) async fn load_history_exports_from_shards(
    api_state: &HarvestApiState,
    query: &HistoryBatchExportQuery,
    decoder: Option<&PayloadCodecs>,
    outcome: &mut LossyDecodeOutcome,
) -> Result<HistoryBatchExportResponse, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let shards = crate::shard_fanout::expected_shards(api_state, &pools)
        .into_iter()
        .collect();
    let source = PgHistorySource {
        pool: &pool,
        pools,
        shards,
    };
    Ok(history_bundle::export_batch(&source, query, decoder, outcome).await)
}

/// Re-read the execution's **mutable** deadline metadata, so a fixture pairs a
/// history and a deadline observed at the same point in the execution's life.
///
/// `deadline_at` is the one candidate field that moves after discovery: pause suspends the SLA
/// clock and resume pushes `deadline_at` forward by the pause span. Candidate discovery and the
/// per-candidate fetch are separate round-trips. The whole export loop runs between them (up to
/// `MAX_SAMPLE_TOTAL` candidates). So a `PAUSED` execution resumed inside that window leaves the
/// discovery-time value *stale and earlier* than its history.
///
/// That direction is the harmful one. `should_continue_as_new()` reads the live shifted
/// `deadline_at`. An earlier deadline reports **less** remaining budget. So replay can trip the
/// checkpoint fraction and emit `ContinueAsNew` where the resumed live worker, seeing the extended
/// deadline, did not. A sampled execution is non-terminal by definition. So its recorded history
/// can never contain that command. The gate then reports a divergence the candidate build did not
/// cause, and goes falsely red.
///
/// Calling this *after* the history load is therefore not merely a narrower
/// window — it flips the residual READ COMMITTED race into the safe direction. A
/// deadline fresher than the history makes the checkpoint **less** likely to
/// fire, which always matches a history carrying no `ContinueAsNew`.
///
/// `execution_timeout` is re-read alongside it, because the same deadline
/// branch uses it as the fallback. It is not known to change after start. But
/// reading both from one row is easier to reason about than proving one of the
/// pair exempt.
async fn reload_execution_deadline(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> Result<Option<(Option<jiff::SignedDuration>, Option<jiff::Timestamp>)>, diesel::result::Error>
{
    use autumn_harvest::schema::harvest_workflow_executions::dsl;

    dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .select((dsl::execution_timeout, dsl::deadline_at))
        .first::<(
            autumn_harvest::time::sql::NullablePgDuration,
            autumn_harvest::time::sql::NullableTimestamp,
        )>(conn)
        .await
        .optional()
        .map(|row| row.map(|(timeout, deadline)| (timeout.into(), deadline.into())))
}

/// Export one selected Postgres candidate into `work`.
///
/// It runs the whole batch pipeline: payload policy, decoding, `max_bytes`
/// and failures. The deadline refresh test exports one candidate through it.
#[cfg(test)]
pub(super) async fn export_history_candidate(
    pool: &HarvestDbPool,
    candidate: &HistoryExportCandidate,
    query: &super::list_filters::HistoryExportQuery,
    work: &mut history_bundle::HistoryBatchExportWork,
    decoder: Option<&PayloadCodecs>,
    outcome: &mut LossyDecodeOutcome,
) {
    let source = PgHistorySource {
        pool,
        pools: BTreeMap::new(),
        shards: Vec::new(),
    };
    history_bundle::export_candidate(
        &source,
        ExportCandidate::from(candidate.clone()),
        query.payload_policy,
        query.max_bytes,
        work,
        decoder,
        outcome,
    )
    .await;
}

/// The candidates of one **logical** shard, newest history first.
///
/// `w.shard_id = $6::INT4` is load-bearing. Two logical shards may share one
/// physical database. A fan-out without it runs this statement twice over
/// the same rows, so each run is exported twice. It mirrors the same
/// predicate on the sample statements.
const HISTORY_EXPORT_CANDIDATES_SQL: &str = r"
SELECT
    w.id AS id,
    w.workflow_name AS workflow_name,
    w.workflow_id AS workflow_id,
    w.shard_id AS shard_id,
    w.state AS state,
    COALESCE(MAX(e.timestamp), w.completed_at, w.started_at, w.created_at) AS last_history_event_at,
    w.execution_timeout AS execution_timeout,
    w.deadline_at AS deadline_at,
    w.parent_id AS parent_id,
    w.context_headers AS context_headers,
    w.queue_name AS queue_name,
    w.start_source AS start_source,
    w.continued_from_exec_id AS continued_from_exec_id
FROM harvest_workflow_executions w
LEFT JOIN harvest_events e
    ON e.workflow_exec_id = w.id
WHERE w.shard_id = $6::INT4
  AND ($1::TEXT IS NULL OR w.workflow_name = $1::TEXT)
  AND (cardinality($2::TEXT[]) = 0 OR w.state = ANY($2::TEXT[]))
GROUP BY w.id, w.workflow_name, w.workflow_id, w.shard_id, w.state, w.completed_at, w.started_at,
         w.created_at, w.execution_timeout, w.deadline_at, w.parent_id, w.context_headers,
         w.queue_name, w.start_source, w.continued_from_exec_id
HAVING ($3::TIMESTAMPTZ IS NULL OR COALESCE(MAX(e.timestamp), w.completed_at, w.started_at, w.created_at) >= $3::TIMESTAMPTZ)
   AND ($4::TIMESTAMPTZ IS NULL OR COALESCE(MAX(e.timestamp), w.completed_at, w.started_at, w.created_at) < $4::TIMESTAMPTZ)
ORDER BY last_history_event_at DESC, w.id DESC
LIMIT $5
";

pub(super) const fn history_export_candidates_sql() -> &'static str {
    HISTORY_EXPORT_CANDIDATES_SQL
}

async fn load_history_export_candidates(
    conn: &mut AsyncPgConnection,
    filters: &HistoryBatchExportQuery,
    shard_id: i32,
) -> HarvestResult<Vec<HistoryExportCandidate>> {
    let limit = i64::try_from(filters.limit).unwrap_or(i64::MAX);
    diesel::sql_query(history_export_candidates_sql())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(
            filters.workflow_name.clone(),
        )
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(filters.states.clone())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(
            filters.updated_after.to_diesel(),
        )
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(
            filters.updated_before.to_diesel(),
        )
        .bind::<diesel::sql_types::BigInt, _>(limit)
        .bind::<diesel::sql_types::Integer, _>(shard_id)
        .load(conn)
        .await
        .map_err(database_error)
}

// ── Stratified in-flight sample export ──────────────────────────────

/// Take at most `$3` in-flight executions **per workflow type**, oldest first,
/// and report each type's full in-flight population on this shard.
///
/// One statement, two window functions:
/// * `ROW_NUMBER() OVER (PARTITION BY workflow_name …)` performs the
///   stratification. Without it a plain `LIMIT` returns only the noisiest
///   workflow type's rows. That is the exact failure this route exists to
///   prevent.
/// * `COUNT(*) OVER (PARTITION BY workflow_name)` reports the population the
///   sample was drawn from. Computing it in the *same* statement makes
///   `sampled <= in_flight_total` true by construction. A second query could
///   observe a different snapshot and report a sample larger than its own
///   population.
///
/// Deliberately no `harvest_events` join. The batch export needs one for
/// `last_history_event_at`, but only as a sort key; the column never reaches
/// the export document. So the sample orders by the indexed `started_at`
/// instead, and stays cheap on a large in-flight fleet.
///
/// Two clauses in the `WHERE` are load-bearing beyond the caller's filters:
/// * `w.shard_id = $4::INT4`. Two **logical** shards may share one physical
///   database. A fan-out without it would run this statement twice over the
///   same rows. `in_flight_total` would double, corrupting the denominator the
///   manifest exists to state honestly. And every execution would be sampled
///   twice, halving real per-type coverage. Mirrors the same predicate on
///   `execution::COUNT_WHERE_CLAUSE` and `schedule_run_state_summary`.
/// * `NOT starts_with(w.workflow_name, '__harvest_canary_probe')`. The built-in
///   liveness canary is engine-internal, and no user gate binary
///   registers it. So a sampled probe would land in `blocked` and pin the gate
///   at exit 2 on every deployment that enables it. `starts_with`, not
///   `LIKE '…%'`: the prefix is underscore-heavy and `_` is a single-character
///   `LIKE` wildcard, so a `LIKE` form would over-match real workflow names.
///   The literal mirrors `canary::CANARY_WORKFLOW_NAME_PREFIX`, kept in sync by
///   `the_canary_exclusion_literal_matches_the_canary_prefix_constant`.
///
/// # Why the row limit is not simply `rn <= per_workflow`
///
/// `per_workflow` bounds each *type*, but nothing bounds the number of types,
/// so the returned set is `types × per_workflow`. `stratify_sample_rows` then
/// discards all but `MAX_SAMPLE_TOTAL` of it — after the whole superset has
/// been decoded into `HistorySampleCandidate`s, strings and `context_headers`
/// JSON included. At 2,000 in-flight types and `per_workflow = 500`, a shard
/// materializes a million rows to keep 2,000. The management API is a shared
/// service, so a routine authenticated CI export must not be able to exhaust
/// it.
///
/// So the per-type limit applied here is the *effective* share the global
/// budget will allow — `LEAST(per_workflow, GREATEST(MAX_SAMPLE_TOTAL / types,
/// 1))` — mirroring `stratify_sample_rows`'s own `effective_per_workflow`.
/// `types` is counted over `ranked`, which is unfiltered, so it is this shard's
/// true distinct-type count.
///
/// Three properties make this safe rather than merely smaller:
///
/// * **The sample is unchanged.** A shard sees at most the types the union
///   sees. So its share (`MAX/types_shard`) is never *smaller* than the global
///   share (`MAX/types_union`) the stratifier will apply. Each shard therefore
///   still returns a superset of its contribution to the global top-N, which is
///   the property the cross-shard union relies on.
/// * **The population census survives.** `GREATEST(…, 1)` floors the limit at
///   one row per type. `shard_population` reads `in_flight_total` from the
///   first row of each name partition. So no type can drop out of the
///   manifest, and `zero_coverage_types` and the coverage denominator depend
///   on that.
/// * **The common case is unaffected.** The global budget only binds at
///   `types × per_workflow > MAX_SAMPLE_TOTAL`; below that `LEAST` selects
///   the caller's own `per_workflow`.
///
/// The database-side work is the same either way: `COUNT(*) OVER (PARTITION
/// BY …)` already scans every in-flight row. So this narrows what crosses the
/// wire and lands in process memory, which is where the cost is.
const HISTORY_SAMPLE_CANDIDATES_OLDEST_SQL: &str = r"
WITH ranked AS (
    SELECT
        w.id AS id,
        w.workflow_name AS workflow_name,
        w.workflow_id AS workflow_id,
        w.shard_id AS shard_id,
        w.state AS state,
        w.started_at AS started_at,
        w.execution_timeout AS execution_timeout,
        w.deadline_at AS deadline_at,
        w.parent_id AS parent_id,
        w.context_headers AS context_headers,
        w.queue_name AS queue_name,
        w.start_source AS start_source,
        w.continued_from_exec_id AS continued_from_exec_id,
        ROW_NUMBER() OVER (
            PARTITION BY w.workflow_name
            ORDER BY w.started_at ASC, w.id ASC
        ) AS rn,
        COUNT(*) OVER (PARTITION BY w.workflow_name) AS in_flight_total
    FROM harvest_workflow_executions w
    WHERE w.shard_id = $4::INT4
      AND w.state = ANY($1::TEXT[])
      AND ($2::TEXT IS NULL OR w.workflow_name = $2::TEXT)
      AND NOT starts_with(w.workflow_name, '__harvest_canary_probe')
),
type_count AS (
    SELECT COUNT(*)::BIGINT AS types FROM (SELECT DISTINCT workflow_name FROM ranked) d
)
SELECT id, workflow_name, workflow_id, shard_id, state, started_at,
       execution_timeout, deadline_at, parent_id, context_headers, queue_name,
       start_source, continued_from_exec_id, in_flight_total
FROM ranked, type_count
WHERE rn <= LEAST($3, GREATEST($5 / GREATEST(type_count.types, 1), 1))
ORDER BY workflow_name ASC, rn ASC
";

/// Newest-first variant of [`HISTORY_SAMPLE_CANDIDATES_OLDEST_SQL`].
///
/// A separate constant because `ORDER BY` direction cannot be bound as a
/// parameter, and interpolating it would be a SQL-injection seam. The two
/// statements differ **only** in the `ROW_NUMBER()` window's sort direction.
const HISTORY_SAMPLE_CANDIDATES_NEWEST_SQL: &str = r"
WITH ranked AS (
    SELECT
        w.id AS id,
        w.workflow_name AS workflow_name,
        w.workflow_id AS workflow_id,
        w.shard_id AS shard_id,
        w.state AS state,
        w.started_at AS started_at,
        w.execution_timeout AS execution_timeout,
        w.deadline_at AS deadline_at,
        w.parent_id AS parent_id,
        w.context_headers AS context_headers,
        w.queue_name AS queue_name,
        w.start_source AS start_source,
        w.continued_from_exec_id AS continued_from_exec_id,
        ROW_NUMBER() OVER (
            PARTITION BY w.workflow_name
            ORDER BY w.started_at DESC, w.id DESC
        ) AS rn,
        COUNT(*) OVER (PARTITION BY w.workflow_name) AS in_flight_total
    FROM harvest_workflow_executions w
    WHERE w.shard_id = $4::INT4
      AND w.state = ANY($1::TEXT[])
      AND ($2::TEXT IS NULL OR w.workflow_name = $2::TEXT)
      AND NOT starts_with(w.workflow_name, '__harvest_canary_probe')
),
type_count AS (
    SELECT COUNT(*)::BIGINT AS types FROM (SELECT DISTINCT workflow_name FROM ranked) d
)
SELECT id, workflow_name, workflow_id, shard_id, state, started_at,
       execution_timeout, deadline_at, parent_id, context_headers, queue_name,
       start_source, continued_from_exec_id, in_flight_total
FROM ranked, type_count
WHERE rn <= LEAST($3, GREATEST($5 / GREATEST(type_count.types, 1), 1))
ORDER BY workflow_name ASC, rn ASC
";

pub(super) const fn history_sample_candidates_sql(
    order: autumn_harvest::replay_sample::SampleOrder,
) -> &'static str {
    match order {
        autumn_harvest::replay_sample::SampleOrder::Oldest => HISTORY_SAMPLE_CANDIDATES_OLDEST_SQL,
        autumn_harvest::replay_sample::SampleOrder::Newest => HISTORY_SAMPLE_CANDIDATES_NEWEST_SQL,
    }
}

/// Load one **logical shard's** sample candidates.
///
/// `shard_id` is the logical shard being inspected, not a caller filter — the
/// caller's `--shard-id` is applied by skipping shards in the fan-out. It is
/// bound separately because a connection can serve more than one logical shard
/// (see the predicate's rationale on `HISTORY_SAMPLE_CANDIDATES_OLDEST_SQL`).
async fn load_history_sample_candidates(
    conn: &mut AsyncPgConnection,
    filters: &HistorySampleExportQuery,
    shard_id: i32,
) -> HarvestResult<Vec<HistorySampleCandidate>> {
    let per_workflow = i64::try_from(filters.per_workflow).unwrap_or(i64::MAX);
    // Bound so this shard cannot return a superset the global stratifier will
    // only throw away. See the statement's own "why the row limit is not
    // simply `rn <= per_workflow`".
    let max_sample_total =
        i64::try_from(autumn_harvest::replay_sample::MAX_SAMPLE_TOTAL).unwrap_or(i64::MAX);
    diesel::sql_query(history_sample_candidates_sql(filters.order))
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(filters.states.clone())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(
            filters.workflow_name.clone(),
        )
        .bind::<diesel::sql_types::BigInt, _>(per_workflow)
        .bind::<diesel::sql_types::Integer, _>(shard_id)
        .bind::<diesel::sql_types::BigInt, _>(max_sample_total)
        .load(conn)
        .await
        .map_err(database_error)
}

/// Run the sample export over every shard the deployment is **expected** to
/// have, not merely every shard this process holds a pool for.
///
/// The distinction is load-bearing for the gate. `pool.iter_shards()` yields
/// only shards wired up in *this* process. But during a shard-add rollout the
/// router's `readable_shards` is widened first (see the `docs/architecture.md`
/// "add a shard" procedure). So a shard can be routable, and already hold
/// in-flight executions, while this node has no pool for it. Enumerating only
/// the pools would omit that shard *silently*. It would appear in neither
/// `inspected_shards` nor `unavailable_shards`, and `SampleStatus::from_counts`
/// derives `Complete` from `unavailable == 0`. The manifest would then claim
/// complete coverage. Even `require_complete_coverage(true)` would certify a
/// candidate build without replaying one of that shard's workflows. That is
/// the exact false green the coverage record exists to prevent.
///
/// So this iterates `shard_fanout::expected_shards` (pools ∪ router-known). It
/// records a shard with no resolvable pool as `unavailable`, the same treatment
/// every other cross-shard read in the repo gives it.
pub(super) async fn load_history_sample_from_shards(
    api_state: &HarvestApiState,
    query: &HistorySampleExportQuery,
    decoder: Option<&PayloadCodecs>,
    outcome: &mut LossyDecodeOutcome,
) -> Result<HistorySampleExportResponse, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let shards = crate::shard_fanout::expected_shards(api_state, &pools)
        .into_iter()
        .collect();
    let source = PgHistorySource {
        pool: &pool,
        pools,
        shards,
    };
    Ok(history_bundle::export_sample(&source, query, decoder, outcome).await)
}
