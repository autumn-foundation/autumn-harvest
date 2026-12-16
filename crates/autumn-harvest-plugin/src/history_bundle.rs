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
#[derive(Debug)]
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
