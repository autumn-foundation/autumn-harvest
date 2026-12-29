//! The batch history export of `GET /admin/history/exports`, shared by both
//! backends.
//!
//! Each backend reads its candidate runs and loads each history. This module
//! holds the rest. That is the shard walk, the global order and the limit.
//! It also holds the document of each run, the failures, the shard coverage
//! and the response. The
//! stratified sample export of `GET /admin/history/export-sample` exports
//! each of its runs with [`export_candidate`] too.

use std::future::Future;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::error::HarvestError;
use autumn_harvest::history_export::{
    HistoryExportDocument, HistoryExportError, HistoryExportRun, HistoryPayloadPolicy,
};
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::types::ExecutionId;
use autumn_web::reexports::axum;
use axum::response::IntoResponse;
use serde::Serialize;

use crate::api::ExternalHandoffShardCoverage;
use crate::shard_fanout::UnavailableShard;

/// The reason of a candidate whose run row vanished before its export.
///
/// Retention collects a run and its events in one transaction. A history in
/// hand then describes a run that no longer exists.
pub const VANISHED_REASON: &str =
    "execution row disappeared between its history load and deadline refresh";

/// The reason of a requested shard that no source can read.
pub const NO_POOL_REASON: &str = "shard pool is not configured";

/// The history of one candidate, as its backend loads it.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum CandidateHistory {
    /// The stored history, and the deadline fields read after it.
    Loaded {
        /// The stored history. A codec envelope stays an envelope.
        events: Vec<WorkflowEvent>,
        /// The declared execution timeout of the run.
        execution_timeout: Option<jiff::SignedDuration>,
        /// The live deadline of the run.
        deadline_at: Option<jiff::Timestamp>,
    },
    /// The candidate cannot be exported soundly any more, for this reason.
    Dropped(String),
    /// A read failed, for this reason.
    Failed(String),
}

/// One run that a backend selected for export.
#[derive(Debug, Clone)]
pub struct ExportCandidate {
    /// The run fields that the document carries. The load refreshes the
    /// deadline fields.
    pub run: HistoryExportRun,
    /// The time of the newest event of the run. It orders the candidates.
    pub last_history_event_at: jiff::Timestamp,
}

/// The candidate reads and the history loads of one backend.
pub trait HistoryBundleSource: Sync {
    /// The shards to inspect, in order.
    fn shards(&self) -> Vec<i32>;

    /// The candidates of `shard_id` for `query`, newest history first, at
    /// most `query.limit`. An error makes the shard unavailable.
    fn candidates(
        &self,
        shard_id: i32,
        query: &HistoryBatchExportQuery,
    ) -> impl Future<Output = Result<Vec<ExportCandidate>, String>> + Send;

    /// The history of `candidate`. The deadline fields are read after the
    /// history. A deadline fresher than the history then makes a
    /// continue-as-new check less likely to fire in a replay. That outcome
    /// always matches a history with no `ContinueAsNew`.
    fn load(&self, candidate: &ExportCandidate) -> impl Future<Output = CandidateHistory> + Send;

    /// The sample candidates of `shard_id` for `query`.
    ///
    /// Each workflow type gives its first runs in the start order of
    /// `query`, at most its share of the sample. Each row counts the
    /// in-flight runs of its type on the shard. A canary run never comes
    /// back. An error makes the shard unavailable.
    fn sample_candidates(
        &self,
        shard_id: i32,
        query: &HistorySampleExportQuery,
    ) -> impl Future<Output = Result<Vec<SampleCandidate>, String>> + Send;
}

/// Parsed `GET /admin/history/exports` query.
#[derive(Debug, Clone)]
pub struct HistoryBatchExportQuery {
    pub(crate) payload_policy: HistoryPayloadPolicy,
    pub(crate) max_bytes: usize,
    pub(crate) workflow_name: Option<String>,
    pub(crate) states: Vec<String>,
    pub(crate) updated_after: Option<jiff::Timestamp>,
    pub(crate) updated_before: Option<jiff::Timestamp>,
    pub(crate) shard_id: Option<i32>,
    pub(crate) limit: usize,
}

/// The body of `GET /admin/history/exports`.
#[derive(Debug, Serialize)]
pub struct HistoryBatchExportResponse {
    pub(crate) status: String,
    pub(crate) observed_at: jiff::Timestamp,
    pub(crate) payload_policy: HistoryPayloadPolicy,
    pub(crate) filters: HistoryBatchExportFiltersResponse,
    pub(crate) exports: Vec<HistoryExportDocument>,
    pub(crate) failures: Vec<HistoryExportFailure>,
    pub(crate) shard_coverage: ExternalHandoffShardCoverage,
}

/// The filters of the request, as the response echoes them.
#[derive(Debug, Serialize)]
pub struct HistoryBatchExportFiltersResponse {
    pub(crate) workflow_name: Option<String>,
    pub(crate) states: Vec<String>,
    pub(crate) updated_after: Option<jiff::Timestamp>,
    pub(crate) updated_before: Option<jiff::Timestamp>,
    pub(crate) shard_id: Option<i32>,
    pub(crate) limit: usize,
    pub(crate) max_bytes: usize,
}

/// One selected run that the export could not produce a document for.
#[derive(Debug, Serialize)]
pub struct HistoryExportFailure {
    pub(crate) execution_id: Option<String>,
    pub(crate) shard_id: i32,
    pub(crate) reason: String,
    pub(crate) actual_bytes: Option<usize>,
    pub(crate) max_bytes: Option<usize>,
}

/// The state of one export while it runs.
#[derive(Debug, Default)]
pub struct HistoryBatchExportWork {
    pub(crate) candidates: Vec<ExportCandidate>,
    pub(crate) exports: Vec<HistoryExportDocument>,
    pub(crate) failures: Vec<HistoryExportFailure>,
    pub(crate) inspected_shards: Vec<i32>,
    pub(crate) matched_shards: Vec<i32>,
    pub(crate) unavailable_shards: Vec<UnavailableShard>,
    pub(crate) saw_requested_shard: bool,
}

impl HistoryBatchExportWork {
    pub(crate) fn note_unavailable(&mut self, shard_id: i32, reason: String) {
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
    ///   response `status` to `partial`. The gate honours that only under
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
    pub(crate) fn note_dropped_candidate(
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

    pub(crate) fn normalize_coverage(&mut self) {
        self.inspected_shards.sort_unstable();
        self.inspected_shards.dedup();
        self.matched_shards.sort_unstable();
        self.matched_shards.dedup();
        self.unavailable_shards.sort_by_key(|shard| shard.shard_id);
    }

    pub(crate) fn status(&self) -> String {
        if self.unavailable_shards.is_empty() && self.failures.is_empty() {
            "complete"
        } else {
            "partial"
        }
        .to_string()
    }
}

/// Run `GET /admin/history/exports` over `source`.
///
/// `decoder` decodes each document before its `max_bytes` check, so the size
/// of a document is the size the caller receives. `outcome` counts each
/// decode, including that of a document the check then refuses.
pub async fn export_batch<S: HistoryBundleSource>(
    source: &S,
    query: &HistoryBatchExportQuery,
    decoder: Option<&PayloadCodecs>,
    outcome: &mut LossyDecodeOutcome,
) -> HistoryBatchExportResponse {
    let mut work = HistoryBatchExportWork::default();
    collect_candidates(source, query, &mut work).await;
    export_selected(source, query, &mut work, decoder, outcome).await;
    if let Some(shard_id) = query.shard_id
        && !work.saw_requested_shard
    {
        work.note_unavailable(shard_id, NO_POOL_REASON.to_string());
    }
    work.normalize_coverage();
    batch_response(query, work)
}

/// Read the candidates of each shard of `source` that `query` names.
///
/// A shard counts as inspected only once its read succeeds. A shard whose
/// read fails is then in one list only, the unavailable list.
async fn collect_candidates<S: HistoryBundleSource>(
    source: &S,
    query: &HistoryBatchExportQuery,
    work: &mut HistoryBatchExportWork,
) {
    for shard_id in source.shards() {
        if query.shard_id.is_some_and(|target| target != shard_id) {
            continue;
        }
        work.saw_requested_shard = true;
        match source.candidates(shard_id, query).await {
            Ok(rows) => {
                work.inspected_shards.push(shard_id);
                if !rows.is_empty() {
                    work.matched_shards.push(shard_id);
                }
                work.candidates.extend(rows);
            }
            Err(reason) => work.note_unavailable(shard_id, reason),
        }
    }
}

/// Sort the candidates of every shard by one global key, then export them
/// until `query.limit` documents exist. A failure takes no slot of the limit.
async fn export_selected<S: HistoryBundleSource>(
    source: &S,
    query: &HistoryBatchExportQuery,
    work: &mut HistoryBatchExportWork,
    decoder: Option<&PayloadCodecs>,
    outcome: &mut LossyDecodeOutcome,
) {
    sort_candidates(&mut work.candidates);
    let candidates = std::mem::take(&mut work.candidates);
    for candidate in candidates {
        if work.exports.len() >= query.limit {
            break;
        }
        export_candidate(
            source,
            candidate,
            query.payload_policy,
            query.max_bytes,
            work,
            decoder,
            outcome,
        )
        .await;
    }
}

/// Newest history first. Ties go to the larger run id.
pub fn sort_candidates(candidates: &mut [ExportCandidate]) {
    candidates.sort_by(|left, right| {
        right
            .last_history_event_at
            .cmp(&left.last_history_event_at)
            .then_with(|| {
                right
                    .run
                    .execution_id
                    .as_uuid()
                    .cmp(&left.run.execution_id.as_uuid())
            })
    });
}

/// Load and export one candidate into `work`: a document, or a failure.
pub async fn export_candidate<S: HistoryBundleSource>(
    source: &S,
    candidate: ExportCandidate,
    payload_policy: HistoryPayloadPolicy,
    max_bytes: usize,
    work: &mut HistoryBatchExportWork,
    decoder: Option<&PayloadCodecs>,
    outcome: &mut LossyDecodeOutcome,
) {
    let shard_id = candidate.run.shard_id;
    let exec_id = candidate.run.execution_id;
    let (events, execution_timeout, deadline_at) = match source.load(&candidate).await {
        CandidateHistory::Loaded {
            events,
            execution_timeout,
            deadline_at,
        } => (events, execution_timeout, deadline_at),
        // A selected candidate that cannot be exported soundly is a failure
        // that the gate sees, not a silent omission.
        CandidateHistory::Dropped(reason) => {
            work.note_dropped_candidate(shard_id, &exec_id, &reason);
            return;
        }
        CandidateHistory::Failed(reason) => {
            work.failures.push(HistoryExportFailure {
                execution_id: Some(exec_id.to_string()),
                shard_id,
                reason,
                actual_bytes: None,
                max_bytes: None,
            });
            return;
        }
    };
    let mut run = candidate.run;
    run.execution_timeout = execution_timeout;
    run.deadline_at = deadline_at;
    match run.export(events, payload_policy, max_bytes, decoder, outcome) {
        Ok(document) => work.exports.push(document),
        Err(HistoryExportError::SizeLimitExceeded {
            actual_bytes,
            max_bytes,
        }) => work.failures.push(HistoryExportFailure {
            execution_id: Some(exec_id.to_string()),
            shard_id,
            reason: "history export exceeds max_bytes".to_string(),
            actual_bytes: Some(actual_bytes),
            max_bytes: Some(max_bytes),
        }),
        Err(error) => work.failures.push(HistoryExportFailure {
            execution_id: Some(exec_id.to_string()),
            shard_id,
            reason: error.to_string(),
            actual_bytes: None,
            max_bytes: None,
        }),
    }
}

/// The response of one finished export.
fn batch_response(
    query: &HistoryBatchExportQuery,
    work: HistoryBatchExportWork,
) -> HistoryBatchExportResponse {
    HistoryBatchExportResponse {
        status: work.status(),
        observed_at: jiff::Timestamp::now(),
        payload_policy: query.payload_policy,
        filters: HistoryBatchExportFiltersResponse {
            workflow_name: query.workflow_name.clone(),
            states: query.states.clone(),
            updated_after: query.updated_after,
            updated_before: query.updated_before,
            shard_id: query.shard_id,
            limit: query.limit,
            max_bytes: query.max_bytes,
        },
        exports: work.exports,
        failures: work.failures,
        shard_coverage: ExternalHandoffShardCoverage {
            inspected: work.inspected_shards,
            matched: work.matched_shards,
            unavailable: work.unavailable_shards,
        },
    }
}

// ── Stratified in-flight sample export ───────────────────────────────────────

/// Parsed `GET /admin/history/export-sample` query.
#[derive(Debug, Clone)]
pub struct HistorySampleExportQuery {
    pub(crate) payload_policy: HistoryPayloadPolicy,
    pub(crate) max_bytes: usize,
    pub(crate) workflow_name: Option<String>,
    /// Already normalized to a non-terminal set by
    /// [`autumn_harvest::replay_sample::normalize_sample_states`].
    pub(crate) states: Vec<String>,
    pub(crate) per_workflow: usize,
    pub(crate) order: autumn_harvest::replay_sample::SampleOrder,
    pub(crate) shard_id: Option<i32>,
}

/// The body of `GET /admin/history/export-sample`.
#[derive(Debug, Serialize)]
pub struct HistorySampleExportResponse {
    pub(crate) status: String,
    pub(crate) observed_at: jiff::Timestamp,
    pub(crate) payload_policy: HistoryPayloadPolicy,
    pub(crate) filters: HistorySampleExportFiltersResponse,
    /// The portable coverage record written verbatim into the bundle as
    /// `harvest-sample-manifest.json`.
    pub(crate) manifest: autumn_harvest::replay_sample::SampleManifest,
    pub(crate) exports: Vec<HistoryExportDocument>,
    pub(crate) failures: Vec<HistoryExportFailure>,
    pub(crate) shard_coverage: ExternalHandoffShardCoverage,
}

/// The filters of the sample request, as the response echoes them.
#[derive(Debug, Serialize)]
pub struct HistorySampleExportFiltersResponse {
    pub(crate) workflow_name: Option<String>,
    pub(crate) states: Vec<String>,
    /// The **effective** (clamped) per-type cap, so an over-large request is
    /// visibly bounded rather than silently honoured.
    pub(crate) per_workflow: usize,
    pub(crate) order: &'static str,
    pub(crate) shard_id: Option<i32>,
    pub(crate) max_bytes: usize,
}

/// One in-flight run that a backend selected for the sample.
///
/// It carries `started_at`, the stratification key, and `in_flight_total`.
/// That is the population of this workflow type on its shard, for the
/// coverage report.
#[derive(Debug, Clone)]
pub struct SampleCandidate {
    /// The run fields that the document carries. The load refreshes the
    /// deadline fields.
    pub run: HistoryExportRun,
    /// The start time of the run.
    pub started_at: jiff::Timestamp,
    /// The in-flight runs of this workflow type on the shard of this run,
    /// counted by the read that selected it.
    pub in_flight_total: u64,
}

impl SampleCandidate {
    /// Reuse the whole batch-export pipeline (payload policy, decoding, `max_bytes`, failure
    /// reporting) rather than forking it.
    ///
    /// `last_history_event_at` is only a sort and filter key in the batch
    /// export. The export document never carries it. So `started_at` fills it
    /// at no cost, and one export path remains.
    pub fn into_export_candidate(self) -> ExportCandidate {
        ExportCandidate {
            run: self.run,
            last_history_event_at: self.started_at,
        }
    }
}

#[derive(Debug, Default)]
pub struct HistorySampleExportWork {
    /// Reused wholesale so the sample export shares one export pipeline with the batch export
    /// (payload policy, decoding, `max_bytes`, failures).
    pub(crate) batch: HistoryBatchExportWork,
    /// One entry per shard: the in-flight population per workflow type on that
    /// shard. Summed into the manifest denominator after the fan-out.
    pub(crate) per_shard_population:
        Vec<Vec<autumn_harvest::replay_sample::SampleWorkflowCoverage>>,
    /// Sample rows from every shard, globally re-stratified before export.
    pub(crate) sample_rows: Vec<SampleCandidate>,
    /// Set when the export stopped early on
    /// [`autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES`].
    ///
    /// The manifest then reports the cut, rather than presenting a
    /// quietly-trimmed bundle as the sample that was asked for.
    pub(crate) truncated_by_size: bool,
}

/// Extract the per-workflow-type in-flight population from one shard's rows.
///
/// The window `COUNT(*)` is constant within a workflow-name partition. So the
/// first row per name carries the whole population for that shard, including
/// the part beyond `per_workflow` that this shard did not return.
pub fn shard_population(
    rows: &[SampleCandidate],
) -> Vec<autumn_harvest::replay_sample::SampleWorkflowCoverage> {
    let mut seen: std::collections::BTreeMap<&str, u64> = std::collections::BTreeMap::new();
    for row in rows {
        seen.entry(row.run.workflow_name.as_str())
            .or_insert(row.in_flight_total);
    }
    seen.into_iter()
        .map(|(workflow_name, in_flight_total)| {
            autumn_harvest::replay_sample::SampleWorkflowCoverage {
                workflow_name: workflow_name.to_string(),
                // Both filled in after export from the documents actually
                // written, so a size-limit failure is never counted as a
                // sample.
                sampled: 0,
                in_flight_total,
                sampled_execution_ids: Vec::new(),
            }
        })
        .collect()
}

/// Re-apply the per-type cap **globally** after the cross-shard union.
///
/// Each shard already returned its own top-`per_workflow`. So the union is a superset of the global
/// top-`per_workflow`: an execution in the global top-N is necessarily in its own shard's top-N.
/// Re-sorting by the same key and truncating therefore yields exactly the global stratified sample.
/// The per-type cap is then a fleet-wide cap, not a per-shard one.
///
/// `MAX_SAMPLE_TOTAL` additionally bounds the whole response; the resulting shortfall is visible in
/// the manifest as `sampled < in_flight_total`.
pub fn stratify_sample_rows(
    rows: &mut Vec<SampleCandidate>,
    per_workflow: usize,
    order: autumn_harvest::replay_sample::SampleOrder,
) {
    let newest = order == autumn_harvest::replay_sample::SampleOrder::Newest;
    rows.sort_by(|left, right| {
        left.run
            .workflow_name
            .cmp(&right.run.workflow_name)
            .then_with(|| {
                let by_time = left.started_at.cmp(&right.started_at).then_with(|| {
                    left.run
                        .execution_id
                        .as_uuid()
                        .cmp(&right.run.execution_id.as_uuid())
                });
                if newest { by_time.reverse() } else { by_time }
            })
    });

    // Spread the global budget across types instead of letting the
    // alphabetically-earliest ones drink it dry.
    //
    // Rows are sorted by `workflow_name` first. A naive running `total` guard
    // hands the whole `MAX_SAMPLE_TOTAL` budget to the types that sort first,
    // and leaves the rest with ZERO fixtures. The manifest still reports
    // `complete` (its status is shard-derived, not coverage-derived), and the
    // gate exits 0. That is a silent false pass: a release certified against
    // workflow types the gate never looked at. It is the same "noisy type
    // crowds out the quiet ones" failure the per-type cap exists to prevent,
    // reintroduced on the alphabetical axis. It triggers at
    // `types * per_workflow > MAX_SAMPLE_TOTAL`, i.e. 41 types at the default
    // `per_workflow = 50`.
    //
    // Giving every type an equal floor is a no-op whenever the global budget
    // does not bind (`MAX_SAMPLE_TOTAL / types >= per_workflow`), so the common
    // case is unchanged.
    let type_count = rows
        .iter()
        .map(|row| row.run.workflow_name.as_str())
        .dedup_count_sorted();
    // `checked_div` rather than a `type_count == 0` guard around `/`: an empty
    // row set means no type binds the global budget, so the caller's
    // `per_workflow` stands unchanged.
    let effective_per_workflow = autumn_harvest::replay_sample::MAX_SAMPLE_TOTAL
        .checked_div(type_count)
        .map_or(per_workflow, |share| per_workflow.min(share.max(1)));

    let mut taken_for_name = 0usize;
    let mut total = 0usize;
    let mut current: Option<&str> = None;
    let mut keep = Vec::with_capacity(rows.len());
    for row in rows.iter() {
        if current != Some(row.run.workflow_name.as_str()) {
            current = Some(row.run.workflow_name.as_str());
            taken_for_name = 0;
        }
        keep.push(
            taken_for_name < effective_per_workflow
                && total < autumn_harvest::replay_sample::MAX_SAMPLE_TOTAL,
        );
        if *keep.last().unwrap_or(&false) {
            taken_for_name += 1;
            total += 1;
        }
    }
    let mut iter = keep.into_iter();
    rows.retain(|_| iter.next().unwrap_or(false));
}

/// Count distinct adjacent values in an already-sorted iterator.
///
/// A tiny local helper so `stratify_sample_rows` can size the per-type budget
/// without allocating a set over every candidate row.
trait DedupCountSorted<'a> {
    fn dedup_count_sorted(self) -> usize;
}

impl<'a, I: Iterator<Item = &'a str>> DedupCountSorted<'a> for I {
    fn dedup_count_sorted(self) -> usize {
        let mut count = 0usize;
        let mut previous: Option<&'a str> = None;
        for value in self {
            if previous != Some(value) {
                count += 1;
                previous = Some(value);
            }
        }
        count
    }
}

/// Read the sample candidates of each shard of `source` that `query` names.
///
/// A shard counts as inspected only once its read succeeds. A shard whose
/// read fails is then in one list only, the unavailable list.
async fn collect_sample_candidates<S: HistoryBundleSource>(
    source: &S,
    query: &HistorySampleExportQuery,
    work: &mut HistorySampleExportWork,
) {
    for shard_id in source.shards() {
        if query.shard_id.is_some_and(|target| target != shard_id) {
            continue;
        }
        work.batch.saw_requested_shard = true;
        let rows = match source.sample_candidates(shard_id, query).await {
            Ok(rows) => rows,
            Err(reason) => {
                work.batch.note_unavailable(shard_id, reason);
                continue;
            }
        };
        // Recorded only once the query succeeded. Counting a shard as inspected
        // when its connection was acquired puts a failed shard in *both* lists.
        // `SampleStatus::from_counts` reads `inspected == 0` as its
        // "unavailable" signal. So on a single-shard deployment a failing query
        // would report `partial` (one shard supposedly inspected), not
        // `unavailable`. That understates the outage in the record the gate uses
        // to decide whether coverage was proven.
        work.batch.inspected_shards.push(shard_id);
        if !rows.is_empty() {
            work.batch.matched_shards.push(shard_id);
        }
        work.per_shard_population.push(shard_population(&rows));
        work.sample_rows.extend(rows);
    }
}

/// Stratify the union of the shard rows, then export each row until the byte
/// budget runs out.
async fn export_sampled_candidates<S: HistoryBundleSource>(
    source: &S,
    query: &HistorySampleExportQuery,
    work: &mut HistorySampleExportWork,
    decoder: Option<&PayloadCodecs>,
    outcome: &mut LossyDecodeOutcome,
) {
    stratify_sample_rows(&mut work.sample_rows, query.per_workflow, query.order);
    let rows = std::mem::take(&mut work.sample_rows);
    let mut budget = SampleByteBudget::default();
    for row in rows {
        if budget.exhausted() {
            work.truncated_by_size = true;
            break;
        }
        let before = work.batch.exports.len();
        export_candidate(
            source,
            row.into_export_candidate(),
            query.payload_policy,
            query.max_bytes,
            &mut work.batch,
            decoder,
            outcome,
        )
        .await;
        // A candidate that failed (size limit, unreadable shard) records a
        // failure instead of an export. So charge the budget from what was
        // retained, rather than assuming every row costs something.
        let retained = (work.batch.exports.len() > before)
            .then(|| {
                work.batch
                    .exports
                    .last()
                    .map(|document| document.size_limit.actual_bytes)
            })
            .flatten();
        budget.charge_attempt(retained);
    }
}

/// Running total of the bytes one sample export has accumulated in memory.
///
/// [`autumn_harvest::replay_sample::MAX_SAMPLE_TOTAL`] bounds the fixture
/// *count*, but `max_bytes` is per-document and caller-raisable. So the count
/// cap alone leaves the aggregate unbounded: ~20 GiB at the defaults, on a
/// shared management API. This is the aggregate bound.
///
/// Split out as a value rather than inlined, so the two rules that matter are
/// unit-testable without a database. The budget must actually *stop* the loop.
/// A candidate that produced no document must not be charged for one.
#[derive(Debug, Default, Clone, Copy)]
pub struct SampleByteBudget {
    used: usize,
}

impl SampleByteBudget {
    /// Whether no further history should be fetched.
    ///
    /// Checked *before* a fetch. A document's size is not knowable until it is
    /// loaded, so peak retained bytes are the budget plus at most one document.
    pub const fn exhausted(self) -> bool {
        self.used >= autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES
    }

    /// Charge one export attempt.
    ///
    /// `retained` is `None` when the attempt produced a *failure* rather than a
    /// document (over `max_bytes`, unreadable shard). Such an attempt holds no
    /// bytes. Charging it would shrink the budget for histories never retained,
    /// and cut the sample short for free. So the "did this attempt retain
    /// anything?" rule lives here, where it is testable, not in the loop.
    ///
    /// Saturating, so a pathological `max_bytes` cannot wrap the running total
    /// back under the budget and reopen an exhausted export.
    pub const fn charge_attempt(&mut self, retained: Option<usize>) {
        if let Some(bytes) = retained {
            self.used = self.used.saturating_add(bytes);
        }
    }
}

/// Merge the per-shard populations and count what was actually exported.
///
/// A workflow type whose entire sample failed the size limit still appears with `sampled: 0` and
/// its real `in_flight_total`. So an operator never mistakes "nothing was exported for this type"
/// for "this type has nothing in flight".
pub fn build_sample_manifest(
    query: &HistorySampleExportQuery,
    work: &HistorySampleExportWork,
) -> autumn_harvest::replay_sample::SampleManifest {
    let mut per_workflow =
        autumn_harvest::replay_sample::merge_coverage(&work.per_shard_population);

    // Identities, not just a tally. `sampled` alone accepts any substitution
    // that preserves the count. Swap one execution of a type for a duplicate of
    // another, and the number still matches. The gate then cannot tell the
    // bundle it got from a bundle of the right shape. Recording what was
    // written lets it (see `ReplayDriftReport::bundle_inventory_mismatches`).
    let mut exported: std::collections::BTreeMap<&str, Vec<autumn_harvest::ExecutionId>> =
        std::collections::BTreeMap::new();
    for document in &work.batch.exports {
        exported
            .entry(document.workflow_name.as_str())
            .or_default()
            .push(document.execution_id);
    }
    for entry in &mut per_workflow {
        let mut ids = exported
            .get(entry.workflow_name.as_str())
            .cloned()
            .unwrap_or_default();
        // Sorted so two exports of the same sample produce a byte-identical
        // manifest rather than one that differs by export iteration order.
        ids.sort_unstable_by_key(autumn_harvest::ExecutionId::as_uuid);
        // Derived from the same list rather than counted separately, so the
        // count and the identities can never disagree with each other.
        entry.sampled = u64::try_from(ids.len()).unwrap_or(u64::MAX);
        entry.sampled_execution_ids = ids;
    }

    let sampled_total = per_workflow.iter().map(|entry| entry.sampled).sum();
    let in_flight_total = per_workflow.iter().map(|entry| entry.in_flight_total).sum();

    autumn_harvest::replay_sample::SampleManifest {
        generated_at: jiff::Timestamp::now(),
        status: autumn_harvest::replay_sample::SampleStatus::from_counts(
            work.batch.inspected_shards.len(),
            work.batch.unavailable_shards.len(),
        ),
        states: query.states.clone(),
        per_workflow,
        sampled_total,
        in_flight_total,
        unavailable_shards: work
            .batch
            .unavailable_shards
            .iter()
            .map(|shard| format!("shard {}: {}", shard.shard_id, shard.reason))
            .collect(),
        inspected_shards: work.batch.inspected_shards.clone(),
        truncated_by_size: work.truncated_by_size,
        // A selected candidate that failed to export produces a failure, not a
        // document. So `sampled_total` above counts only the survivors and
        // agrees exactly with the bundle. Only this count tells the gate that
        // the sample it replayed is a subset of the sample that was chosen.
        export_failures: work.batch.failures.len() as u64,
    }
}

/// Run `GET /admin/history/export-sample` over `source`.
///
/// `decoder` decodes each document before its `max_bytes` check, as on the
/// batch export. `outcome` counts each decode.
pub async fn export_sample<S: HistoryBundleSource>(
    source: &S,
    query: &HistorySampleExportQuery,
    decoder: Option<&PayloadCodecs>,
    outcome: &mut LossyDecodeOutcome,
) -> HistorySampleExportResponse {
    let mut work = HistorySampleExportWork::default();
    collect_sample_candidates(source, query, &mut work).await;
    export_sampled_candidates(source, query, &mut work, decoder, outcome).await;
    // Only reachable when an explicit `shard_id` names a shard that the
    // source does not list. A listed shard that no read can reach is
    // already unavailable.
    if let Some(shard_id) = query.shard_id
        && !work.batch.saw_requested_shard
    {
        work.batch
            .note_unavailable(shard_id, NO_POOL_REASON.to_string());
    }
    work.batch.normalize_coverage();

    let manifest = build_sample_manifest(query, &work);
    HistorySampleExportResponse {
        status: work.batch.status(),
        observed_at: jiff::Timestamp::now(),
        payload_policy: query.payload_policy,
        filters: HistorySampleExportFiltersResponse {
            workflow_name: query.workflow_name.clone(),
            states: query.states.clone(),
            per_workflow: query.per_workflow,
            order: query.order.as_str(),
            shard_id: query.shard_id,
            max_bytes: query.max_bytes,
        },
        manifest,
        exports: work.batch.exports,
        failures: work.batch.failures,
        shard_coverage: ExternalHandoffShardCoverage {
            inspected: work.batch.inspected_shards,
            matched: work.batch.matched_shards,
            unavailable: work.batch.unavailable_shards,
        },
    }
}

/// The `413` or `500` of a single export that failed.
pub fn history_export_error_response(error: HistoryExportError) -> axum::response::Response {
    match error {
        HistoryExportError::SizeLimitExceeded {
            actual_bytes,
            max_bytes,
        } => (
            axum::http::StatusCode::PAYLOAD_TOO_LARGE,
            axum::Json(serde_json::json!({
                "message": "history export exceeds max_bytes",
                "actual_bytes": actual_bytes,
                "max_bytes": max_bytes,
                "truncation_behavior": "fail"
            })),
        )
            .into_response(),
        HistoryExportError::Serialization(error) => {
            crate::api::map_error(HarvestError::from(error)).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    fn run(id: u128, shard_id: i32) -> HistoryExportRun {
        HistoryExportRun {
            workflow_name: "wf".to_string(),
            workflow_id: Some(format!("wf-{id}")),
            queue_name: None,
            execution_id: ExecutionId::from_uuid(uuid::Uuid::from_u128(id)),
            shard_id,
            state: "COMPLETED".to_string(),
            context_headers: None,
            execution_timeout: None,
            deadline_at: None,
            parent_execution_id: None,
            start_provenance: None,
        }
    }

    fn at(minute: i64) -> jiff::Timestamp {
        jiff::Timestamp::from_second(1_700_000_000 + minute * 60).unwrap()
    }

    /// A source over fixed rows. A shard with no rows entry fails its read.
    struct FakeSource {
        rows: BTreeMap<i32, Vec<ExportCandidate>>,
        shards: Vec<i32>,
        loads: Mutex<BTreeMap<u128, CandidateHistory>>,
    }

    impl HistoryBundleSource for FakeSource {
        fn shards(&self) -> Vec<i32> {
            self.shards.clone()
        }

        // The fake reads memory and never awaits, so each method returns a
        // ready future.
        fn candidates(
            &self,
            shard_id: i32,
            _query: &HistoryBatchExportQuery,
        ) -> impl Future<Output = Result<Vec<ExportCandidate>, String>> + Send {
            std::future::ready(
                self.rows
                    .get(&shard_id)
                    .cloned()
                    .ok_or_else(|| format!("shard {shard_id} is down")),
            )
        }

        fn load(
            &self,
            candidate: &ExportCandidate,
        ) -> impl Future<Output = CandidateHistory> + Send {
            let id = candidate.run.execution_id.as_uuid().as_u128();
            std::future::ready(self.loads.lock().unwrap().remove(&id).unwrap_or_else(|| {
                CandidateHistory::Loaded {
                    events: Vec::new(),
                    execution_timeout: None,
                    deadline_at: Some(at(99)),
                }
            }))
        }

        fn sample_candidates(
            &self,
            shard_id: i32,
            _query: &HistorySampleExportQuery,
        ) -> impl Future<Output = Result<Vec<SampleCandidate>, String>> + Send {
            std::future::ready(
                self.rows
                    .get(&shard_id)
                    .map(|rows| {
                        rows.iter()
                            .map(|row| SampleCandidate {
                                run: row.run.clone(),
                                started_at: row.last_history_event_at,
                                in_flight_total: 1,
                            })
                            .collect()
                    })
                    .ok_or_else(|| format!("shard {shard_id} is down")),
            )
        }
    }

    fn query(limit: usize) -> HistoryBatchExportQuery {
        HistoryBatchExportQuery {
            payload_policy: HistoryPayloadPolicy::Redacted,
            max_bytes: autumn_harvest::history_export::DEFAULT_HISTORY_EXPORT_MAX_BYTES,
            workflow_name: None,
            states: Vec::new(),
            updated_after: None,
            updated_before: None,
            shard_id: None,
            limit,
        }
    }

    fn candidate(id: u128, shard_id: i32, minute: i64) -> ExportCandidate {
        ExportCandidate {
            run: run(id, shard_id),
            last_history_event_at: at(minute),
        }
    }

    fn ids(response: &HistoryBatchExportResponse) -> Vec<u128> {
        response
            .exports
            .iter()
            .map(|document| document.execution_id.as_uuid().as_u128())
            .collect()
    }

    #[tokio::test]
    async fn the_limit_applies_after_one_global_order() {
        let source = FakeSource {
            rows: BTreeMap::from([
                (0, vec![candidate(1, 0, 0), candidate(2, 0, 1)]),
                (1, vec![candidate(3, 1, 2)]),
            ]),
            shards: vec![0, 1],
            loads: Mutex::default(),
        };
        let mut outcome = LossyDecodeOutcome::default();
        let response = export_batch(&source, &query(2), None, &mut outcome).await;
        assert_eq!(ids(&response), vec![3, 2]);
        assert_eq!(response.status, "complete");
        assert_eq!(response.shard_coverage.inspected, vec![0, 1]);
        assert_eq!(response.shard_coverage.matched, vec![0, 1]);
        // The load refreshes the deadline of the document.
        assert_eq!(response.exports[0].deadline_at, Some(at(99)));
    }

    #[tokio::test]
    async fn a_dropped_candidate_is_a_failure_and_an_unavailable_shard() {
        let source = FakeSource {
            rows: BTreeMap::from([(0, vec![candidate(1, 0, 0), candidate(2, 0, 1)])]),
            shards: vec![0],
            loads: Mutex::new(BTreeMap::from([(
                2,
                CandidateHistory::Dropped(VANISHED_REASON.to_string()),
            )])),
        };
        let mut outcome = LossyDecodeOutcome::default();
        let response = export_batch(&source, &query(10), None, &mut outcome).await;
        assert_eq!(ids(&response), vec![1]);
        assert_eq!(response.status, "partial");
        assert_eq!(response.failures.len(), 1);
        assert_eq!(
            response.failures[0].reason,
            format!("shard connection unavailable after selection: {VANISHED_REASON}")
        );
        assert_eq!(response.shard_coverage.unavailable.len(), 1);
        assert_eq!(
            response.shard_coverage.unavailable[0].reason,
            VANISHED_REASON
        );
    }

    #[tokio::test]
    async fn a_failed_read_is_one_failure_and_takes_no_slot_of_the_limit() {
        let source = FakeSource {
            rows: BTreeMap::from([(0, vec![candidate(1, 0, 0), candidate(2, 0, 1)])]),
            shards: vec![0],
            loads: Mutex::new(BTreeMap::from([(
                2,
                CandidateHistory::Failed("disk error".to_string()),
            )])),
        };
        let mut outcome = LossyDecodeOutcome::default();
        let response = export_batch(&source, &query(1), None, &mut outcome).await;
        assert_eq!(ids(&response), vec![1]);
        assert_eq!(response.failures[0].reason, "disk error");
        assert!(response.shard_coverage.unavailable.is_empty());
    }

    #[tokio::test]
    async fn a_failed_shard_read_is_unavailable_and_not_inspected() {
        let source = FakeSource {
            rows: BTreeMap::from([(0, vec![candidate(1, 0, 0)])]),
            shards: vec![0, 1],
            loads: Mutex::default(),
        };
        let mut outcome = LossyDecodeOutcome::default();
        let response = export_batch(&source, &query(10), None, &mut outcome).await;
        assert_eq!(response.status, "partial");
        assert_eq!(response.shard_coverage.inspected, vec![0]);
        assert_eq!(response.shard_coverage.unavailable[0].shard_id, 1);
        assert_eq!(
            response.shard_coverage.unavailable[0].reason,
            "shard 1 is down"
        );
    }

    #[tokio::test]
    async fn a_requested_shard_that_no_source_reads_is_unavailable() {
        let source = FakeSource {
            rows: BTreeMap::from([(0, vec![candidate(1, 0, 0)])]),
            shards: vec![0],
            loads: Mutex::default(),
        };
        let mut wanted = query(10);
        wanted.shard_id = Some(4);
        let mut outcome = LossyDecodeOutcome::default();
        let response = export_batch(&source, &wanted, None, &mut outcome).await;
        assert!(response.exports.is_empty());
        assert_eq!(response.shard_coverage.inspected, Vec::<i32>::new());
        assert_eq!(response.shard_coverage.unavailable[0].shard_id, 4);
        assert_eq!(
            response.shard_coverage.unavailable[0].reason,
            NO_POOL_REASON
        );
    }
}
