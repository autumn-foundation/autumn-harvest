//! The version gate reads, the reachability report and the replay
//! diagnosis on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body:
//!
//! - `GET /admin/version-gates/usage` counts the runs of each recorded
//!   version gate.
//! - `GET /admin/version-gates/retirement-check` names the runs that still
//!   take an old branch of one gate.
//! - `GET /admin/workflow-types/reachability` names the open runs of each
//!   workflow type, so an operator can remove a handler safely.
//! - `POST /workflows/{id}/replay-diagnosis` replays one run on the
//!   handler of this app. It writes nothing.
//! - `POST /admin/workflows/replay-canary` replays a sample of the running
//!   runs on the handlers of this app. It writes one audit row.
//!
//! Each file is one shard, as `super::fanout` names it. A `shard_id` filter
//! that names no file gives an unavailable shard, as a shard with no pool
//! does on Postgres.
//! The pure steps of the Postgres routes build each body, so the two
//! backends cannot drift on a field.

use std::collections::{BTreeMap, BTreeSet};

use autumn_harvest::execution::{REACHABILITY_SAMPLE_CAP, WorkflowTypeNonTerminalCount};
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::version_gate_retirement::{RetirementCheckShardRow, SAMPLE_BLOCKER_LIMIT};
use autumn_harvest::version_usage::{VersionExecutionStateGroup, VersionUsageShardRow};
use autumn_harvest::{ExecutionId, HarvestError, WorkflowEvent};
use autumn_harvest_sqlite::{MarkerVersion, VersionMarkerRow};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Json;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::middleware;
use axum::routing::{get, post};
use jiff::Timestamp;
use serde::Deserialize;

use super::HarvestSqlite;
use super::api::{ApiState, map_error, parse_exec};
use super::owned_reads::FileRead;
use crate::api::HarvestApiState;
use crate::replay_diagnosis::ReplayDiagnosisResponse;
use crate::shard_fanout::ShardObservation;
use crate::version_gate_retirement::{
    RetirementCheckQuery, RetirementCheckReport, RetirementCheckReportFilters,
};
use crate::version_usage::{VersionUsageQuery, VersionUsageReport, VersionUsageReportFilters};
use crate::workflow_reachability::{WorkflowReachabilityQuery, WorkflowReachabilityReport};

/// The version gate, reachability and diagnosis routes. Each needs harvest
/// admin, as on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/admin/version-gates/usage",
            get(version_usage).route_layer(admin.clone()),
        )
        .route(
            "/admin/version-gates/retirement-check",
            get(retirement_check).route_layer(admin.clone()),
        )
        .route(
            "/admin/workflow-types/reachability",
            get(reachability).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/replay-diagnosis",
            post(replay_diagnosis).route_layer(admin.clone()),
        )
        .route(
            "/admin/workflows/replay-canary",
            post(replay_canary).route_layer(admin),
        )
}

/// The state group of a query. An unknown value is `400`, as on Postgres.
fn state_group(raw: Option<&str>) -> Result<VersionExecutionStateGroup, AutumnError> {
    raw.unwrap_or("all")
        .parse::<VersionExecutionStateGroup>()
        .map_err(crate::api::map_error)
}

/// Whether a run in `terminal` state falls in `group`.
const fn in_group(group: VersionExecutionStateGroup, terminal: bool) -> bool {
    match group {
        VersionExecutionStateGroup::All => true,
        VersionExecutionStateGroup::Active => !terminal,
        VersionExecutionStateGroup::Terminal => terminal,
    }
}

/// Read each file with `read`, and map each answer of a file with its
/// shard. A slot of another host answers through its owner, as Postgres
/// reads each shard.
///
/// `shard_filter` keeps one shard only. A filter that names no shard of
/// the request reads as an unavailable shard, as a Postgres pool with no
/// such shard does.
async fn observe<W, R>(
    state: &ApiState,
    shard_filter: Option<i32>,
    read: FileRead,
    map: impl Fn(W, i32) -> Vec<R>,
) -> Vec<ShardObservation<R>>
where
    W: serde::de::DeserializeOwned,
{
    let answers: Vec<ShardObservation<W>> = super::fanout::observe_read_some(state, |shard| {
        shard_filter
            .is_none_or(|wanted| wanted == shard)
            .then(|| read.clone())
    })
    .await;
    let observations = super::fanout::flat_rows(answers, |shard, answer| map(answer, shard));
    let Some(shard_id) = shard_filter else {
        return observations;
    };
    let kept: Vec<_> = observations
        .into_iter()
        .filter(|observation| observation.shard_id == shard_id)
        .collect();
    if kept.is_empty() {
        return vec![ShardObservation {
            shard_id,
            rows: Vec::new(),
            error: Some(format!("shard {shard_id} has no configured storage pool")),
        }];
    }
    kept
}

// ── Version usage ───────────────────────────────────────────────────────────

/// `GET /admin/version-gates/usage`, as on Postgres.
async fn version_usage(
    State(state): State<ApiState>,
    Query(query): Query<VersionUsageQuery>,
) -> Result<Json<VersionUsageReport>, AutumnError> {
    let observed_at = Timestamp::now();
    let group = state_group(query.state_group.as_deref())?;
    let (workflow_name, change_id) = (query.workflow_name.clone(), query.change_id.clone());
    let recorded_version = query.recorded_version;
    let read = FileRead::VersionMarkers {
        workflow_name,
        change_id,
    };
    let observations = observe(
        &state,
        query.shard_id,
        read,
        |markers: Vec<VersionMarkerRow>, shard| {
            usage_rows(&markers, recorded_version, group, shard)
        },
    )
    .await;
    Ok(Json(crate::version_usage::build_report_from_observations(
        observed_at,
        VersionUsageReportFilters {
            workflow_name: query.workflow_name,
            change_id: query.change_id,
            recorded_version: query.recorded_version,
            state_group: group,
            shard_id: query.shard_id,
        },
        observations,
    )))
}

/// The counts of one gate group, with the span of its run starts.
struct GroupCounts {
    active: i64,
    terminal: i64,
    oldest: Timestamp,
    newest: Timestamp,
    /// The open runs, by start, for a sample.
    open: Vec<(Timestamp, uuid::Uuid)>,
}

impl GroupCounts {
    const fn new(started_at: Timestamp) -> Self {
        Self {
            active: 0,
            terminal: 0,
            oldest: started_at,
            newest: started_at,
            open: Vec::new(),
        }
    }

    fn add(&mut self, exec_id: &str, terminal: bool, started_at: Timestamp) {
        if terminal {
            self.terminal += 1;
        } else {
            self.active += 1;
            if let Ok(id) = exec_id.parse() {
                self.open.push((started_at, id));
            }
        }
        self.oldest = self.oldest.min(started_at);
        self.newest = self.newest.max(started_at);
    }
}

/// The key of one gate group: workflow name, change id and version.
type GroupKey = (String, String, u32);

/// Add each run once to the group of its key.
///
/// Postgres counts a run once per group, through a `DISTINCT` on the run
/// and its version. A run that records one gate twice counts once here too.
fn group_runs<'a>(
    runs: impl Iterator<Item = (GroupKey, &'a str, bool, Timestamp)>,
) -> BTreeMap<GroupKey, GroupCounts> {
    let mut seen = BTreeSet::new();
    let mut groups = BTreeMap::<GroupKey, GroupCounts>::new();
    for (key, exec_id, terminal, started_at) in runs {
        if !seen.insert((key.clone(), exec_id.to_owned())) {
            continue;
        }
        groups
            .entry(key)
            .or_insert_with(|| GroupCounts::new(started_at))
            .add(exec_id, terminal, started_at);
    }
    groups
}

/// The Postgres usage rows of the markers in the file.
fn usage_rows(
    markers: &[VersionMarkerRow],
    recorded_version: Option<u32>,
    group: VersionExecutionStateGroup,
    shard_id: i32,
) -> Vec<VersionUsageShardRow> {
    let runs = markers.iter().filter_map(|marker| {
        let MarkerVersion::Plain(version) = marker.version else {
            return None;
        };
        let wanted = recorded_version.is_none_or(|wanted| wanted == version)
            && in_group(group, marker.terminal);
        wanted.then(|| {
            let key = (
                marker.workflow_name.clone(),
                marker.change_id.clone(),
                version,
            );
            (
                key,
                marker.exec_id.as_str(),
                marker.terminal,
                marker.started_at,
            )
        })
    });
    group_runs(runs)
        .into_iter()
        .map(
            |((workflow_name, change_id, recorded_version), counts)| VersionUsageShardRow {
                workflow_name,
                change_id,
                recorded_version,
                active_executions: counts.active,
                terminal_executions: counts.terminal,
                oldest_matching_started_at: counts.oldest,
                newest_matching_started_at: counts.newest,
                shard_id,
            },
        )
        .collect()
}

// ── Retirement check ────────────────────────────────────────────────────────

/// `GET /admin/version-gates/retirement-check`, as on Postgres.
async fn retirement_check(
    State(state): State<ApiState>,
    Query(query): Query<RetirementCheckQuery>,
) -> Result<Json<RetirementCheckReport>, AutumnError> {
    let observed_at = Timestamp::now();
    let group = state_group(query.state_group.as_deref())?;
    let (workflow_name, change_id) = (query.workflow_name.clone(), query.change_id.clone());
    let min_safe_version = query.min_safe_version;
    let read = FileRead::MarkersAndPreGate {
        workflow_name: workflow_name.clone(),
        change_id: change_id.clone(),
    };
    let observations = observe(
        &state,
        query.shard_id,
        read,
        |(markers, pre_gate): (
            Vec<VersionMarkerRow>,
            Vec<autumn_harvest_sqlite::RunStartRow>,
        ),
         shard| {
            let pre_gate = pre_gate
                .into_iter()
                .map(|run| VersionMarkerRow {
                    exec_id: run.exec_id,
                    workflow_name: workflow_name.clone().unwrap_or_default(),
                    terminal: run.terminal,
                    started_at: run.started_at,
                    change_id: change_id.clone(),
                    version: MarkerVersion::Plain(0),
                })
                .collect::<Vec<_>>();
            retirement_rows(&markers, &pre_gate, min_safe_version, group, shard)
        },
    )
    .await;
    Ok(Json(
        crate::version_gate_retirement::build_report_from_observations(
            observed_at,
            RetirementCheckReportFilters {
                change_id: query.change_id,
                min_safe_version: query.min_safe_version,
                workflow_name: query.workflow_name,
                state_group: group,
                shard_id: query.shard_id,
            },
            observations,
        ),
    ))
}

/// The Postgres blocker rows of the markers and the pre-gate runs.
///
/// A marker below `min_safe_version` blocks. An encoded marker counts as
/// version `0`, so it is never left out. A pre-gate run is version `0`.
fn retirement_rows(
    markers: &[VersionMarkerRow],
    pre_gate: &[VersionMarkerRow],
    min_safe_version: u32,
    group: VersionExecutionStateGroup,
    shard_id: i32,
) -> Vec<RetirementCheckShardRow> {
    let sample = usize::try_from(SAMPLE_BLOCKER_LIMIT).unwrap_or(usize::MAX);
    let markers = markers.iter().filter_map(|marker| {
        let version = match marker.version {
            MarkerVersion::Plain(version) if version < min_safe_version => version,
            MarkerVersion::Encoded => 0,
            MarkerVersion::Plain(_) | MarkerVersion::Unreadable => return None,
        };
        Some((marker, version))
    });
    let pre_gate = pre_gate.iter().map(|run| (run, 0));
    let runs = markers
        .chain(pre_gate)
        .filter(|(marker, _)| in_group(group, marker.terminal))
        .map(|(marker, version)| {
            let key = (
                marker.workflow_name.clone(),
                marker.change_id.clone(),
                version,
            );
            (
                key,
                marker.exec_id.as_str(),
                marker.terminal,
                marker.started_at,
            )
        });
    group_runs(runs)
        .into_iter()
        .map(
            |((workflow_name, change_id, recorded_version), mut counts)| {
                counts.open.sort_unstable();
                RetirementCheckShardRow {
                    workflow_name,
                    change_id,
                    recorded_version,
                    active_executions: counts.active,
                    terminal_executions: counts.terminal,
                    oldest_blocker_started_at: counts.oldest,
                    newest_blocker_started_at: counts.newest,
                    sample_active_execution_ids: counts
                        .open
                        .into_iter()
                        .take(sample)
                        .map(|(_, id)| id)
                        .collect(),
                    shard_id,
                }
            },
        )
        .collect()
}

// ── Reachability ────────────────────────────────────────────────────────────

/// `GET /admin/workflow-types/reachability`, as on Postgres.
///
/// The registered types are the workflows and the DAGs of this app.
async fn reachability(
    State(state): State<ApiState>,
    Query(query): Query<WorkflowReachabilityQuery>,
) -> Result<Json<WorkflowReachabilityReport>, AutumnError> {
    let observed_at = Timestamp::now();
    let handle = state.handle()?;
    let catalog = handle.catalog();
    let registered: BTreeSet<String> = catalog
        .workflows
        .iter()
        .map(|info| info.name.to_owned())
        .chain(catalog.dags.iter().map(|dag| dag.name.to_owned()))
        .collect();
    let filter = query.workflow_type.clone();
    let read = FileRead::OpenRunsByWorkflow {
        workflow_type: filter,
        sample_cap: REACHABILITY_SAMPLE_CAP,
    };
    let observations = observe(&state, None, read, |row, _| vec![row]).await;
    Ok(Json(
        crate::workflow_reachability::build_report_from_observations(
            observed_at,
            query.workflow_type,
            &registered,
            observations.into_iter().map(non_terminal_counts).collect(),
        ),
    ))
}

/// The Postgres rows of the open runs of each type.
///
/// A stored id that is not a UUID makes the shard unavailable. The report
/// then fails closed, and never reads as safe.
fn non_terminal_counts(
    observation: ShardObservation<autumn_harvest_sqlite::OpenRunCount>,
) -> ShardObservation<WorkflowTypeNonTerminalCount> {
    let rows = observation
        .rows
        .into_iter()
        .map(|row| {
            let sample_execution_ids = row
                .sample_exec_ids
                .iter()
                .map(|id| id.parse())
                .collect::<Result<_, _>>()?;
            Ok(WorkflowTypeNonTerminalCount {
                workflow_name: row.workflow_name,
                non_terminal_count: row.count,
                oldest_started_at: row.oldest_started_at,
                sample_execution_ids,
            })
        })
        .collect::<Result<Vec<_>, uuid::Error>>();
    match (rows, observation.error) {
        (Ok(rows), error) => ShardObservation {
            shard_id: observation.shard_id,
            rows,
            error,
        },
        (Err(error), _) => ShardObservation {
            shard_id: observation.shard_id,
            rows: Vec::new(),
            error: Some(format!("a stored execution id is not a UUID: {error}")),
        },
    }
}

// ── Replay diagnosis ────────────────────────────────────────────────────────

#[derive(Deserialize)]
struct IdParams {
    id: String,
}

/// The history policy and the query timeout of a replay of `handle`.
///
/// A local driver gives the values of its runtime. A front handle has no
/// runtime. The plugin never changes either value on a runtime. So a front
/// uses the values that each runtime opens with, and both processes replay
/// alike.
async fn replay_settings(
    handle: &HarvestSqlite,
) -> Result<(autumn_harvest::WorkflowHistoryPolicy, std::time::Duration), super::HarvestSqliteError>
{
    if handle.is_front() {
        return Ok((
            autumn_harvest::WorkflowHistoryPolicy::default(),
            autumn_harvest_sqlite::DEFAULT_QUERY_TIMEOUT,
        ));
    }
    handle
        .run(|runtime| (runtime.history_policy(), runtime.query_timeout()))
        .await
}

/// `POST /workflows/{id}/replay-diagnosis`, as on Postgres.
///
/// The verdicts and status codes are those of Postgres:
///
/// - `400` for a malformed id, `404` for an unknown run.
/// - `200` with `not_registered` or `not_replayable_dag` when this app has
///   no handler to replay.
/// - `410` for a terminal run whose history ends before its seal. A replay
///   of that prefix would read as clean.
/// - `408` when the replay runs past the query time limit of the runtime.
///
/// The replay uses the history policy and the app state of the drive. The
/// snapshot carries the stored context headers, as the drive does. This
/// backend stores no start source, so the snapshot carries none. The drive
/// sets no build id, so the replay sets none. The history reads each
/// offloaded payload back and decodes under the read-path gate, as on
/// Postgres. See [`diagnosis_history`].
async fn replay_diagnosis(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Json<ReplayDiagnosisResponse>, AutumnError> {
    let exec = parse_exec(&id)?;
    let handle = state.handle()?;
    let (described, replay) = handle
        .read(move |reader| Ok((reader.describe(exec)?, reader.stored_replay_input(exec)?)))
        .await
        .map_err(map_error)?;
    let text =
        |field: &autumn_harvest_sqlite::Stored<String>| field.value().cloned().unwrap_or_default();
    let workflow_name = replay.workflow_name().to_owned();
    let run_state = text(&described.summary.state);
    let workflow_id = text(&described.summary.workflow_id);

    let catalog = handle.catalog();
    let Some(workflow) = catalog
        .workflows
        .iter()
        .find(|info| info.name == workflow_name)
    else {
        let classic_dag = catalog.dags.iter().any(|dag| dag.name == workflow_name);
        return Ok(Json(if classic_dag {
            crate::replay_diagnosis::not_replayable_dag_response(exec, workflow_name, run_state)
        } else {
            crate::replay_diagnosis::not_registered_response(exec, workflow_name, run_state)
        }));
    };

    let read = DiagnosisRead {
        offloader: catalog.payload_offloader.as_deref(),
        decoder: super::decode::decoder(&state, session).await,
    };
    // A stored header envelope decodes only under the gate, as an export
    // does. With no decoder the replay sees no headers.
    let context_headers = replay.context_headers().cloned().or_else(|| {
        autumn_harvest::history_export::export_headers(
            replay.stored_context_headers(),
            read.decoder.as_ref(),
            &mut LossyDecodeOutcome::default(),
        )
    });
    let events = diagnosis_history(&state, &headers, exec, replay.history(), read).await?;
    let reached_seal = autumn_harvest::executor::history_reached_terminal_seal(&events);
    let terminal = crate::api::is_terminal_state(&run_state);
    if terminal && !reached_seal {
        return Err(crate::api::map_error(HarvestError::HistoryUnavailable {
            exec_id: exec,
            reason: "terminal execution history is incomplete (no terminal seal)".to_string(),
        }));
    }

    let (history_policy, query_timeout) = replay_settings(&handle).await.map_err(map_error)?;
    let snapshot = snapshot(exec, workflow_id, &replay, context_headers, events);
    let replayer = autumn_harvest::testing::WorkflowReplayer::new()
        .with_shared_state(catalog.state())
        .with_history_policy(history_policy)
        .register_fn(workflow_name.clone(), workflow.handler);
    let Ok(report) =
        tokio::time::timeout(query_timeout, replayer.replay_canary_snapshot(snapshot)).await
    else {
        return Err(crate::api::map_error(HarvestError::QueryTimedOut {
            query_name: "replay-diagnosis".to_string(),
            timeout_ms: u64::try_from(query_timeout.as_millis()).unwrap_or(u64::MAX),
        }));
    };
    Ok(Json(crate::replay_diagnosis::reclassify_sealed_mid_await(
        crate::replay_diagnosis::report_to_response(exec, workflow_name, run_state, report),
        terminal,
        reached_seal,
    )))
}

// ── Replay canary ───────────────────────────────────────────────────────────

/// The route template of the canary, for its audit row.
const CANARY_ROUTE: &str = "POST /admin/workflows/replay-canary";

/// The most replays of a canary that run at one time, as on Postgres.
const CANARY_CONCURRENCY: usize = 20;

/// `POST /admin/workflows/replay-canary`, as on Postgres.
///
/// The body, the clamp of `sample_size` and the report are those of
/// Postgres. The sample is the newest running runs, and the report sets
/// `truncated` when more runs wait. A classic DAG run has no handler, so
/// the canary leaves it out of the sample.
///
/// A `queue_name` samples only the runs that store that queue, as on
/// Postgres.
///
/// Each history decodes with the codecs of the runtime. The replay uses the
/// history policy and the app state of the drive, and no build id, as the
/// diagnosis does. The request writes one `workflow.replay_canary` audit
/// row.
async fn replay_canary(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(options): Json<autumn_harvest::testing::canary::ReplayCanaryOptions>,
) -> Result<Json<autumn_harvest::testing::ReplayCanaryReport>, AutumnError> {
    let handle = state.handle()?;
    let result = run_replay_canary(&state, &handle, options).await;
    let (status, summary) = match &result {
        Ok(report) => crate::api::replay_canary_audit(Ok(report)),
        Err(error) => crate::api::replay_canary_audit(Err(&error.to_string())),
    };
    let row = super::ops::Audit {
        operation: autumn_harvest::audit::OP_WORKFLOW_REPLAY_CANARY,
        target_type: autumn_harvest::audit::TARGET_WORKFLOW,
        target_id: None,
        route: CANARY_ROUTE,
    };
    super::ops::audit_row(&state, &headers, &row, status, Some(&summary), None).await;
    result.map(Json).map_err(map_error)
}

/// A replay of one sampled run: its workflow name, its id and its report.
pub(super) type CanaryResult = (String, ExecutionId, autumn_harvest::testing::ReplayReport);

/// The sample and the replays of one canary. The sample reads every file,
/// so a slot-mode canary sees the runs of each slot. A file that cannot be
/// read fails the canary, so a report never reads as clean over it.
///
/// It reads in two steps. The candidates of each file come first, with no
/// history. Then the owner of each file replays the runs of the sample in
/// that file and answers the reports only. So a slot of another host joins
/// the sample, and no history crosses the inbox.
async fn run_replay_canary(
    state: &ApiState,
    handle: &HarvestSqlite,
    options: autumn_harvest::testing::ReplayCanaryOptions,
) -> Result<autumn_harvest::testing::ReplayCanaryReport, super::HarvestSqliteError> {
    let sample_size = options.effective_sample_size();
    let catalog = handle.catalog();
    let dags = catalog.dags.iter().map(|dag| dag.name.to_owned());
    let skipped = autumn_harvest::testing::canary_skipped_names(dags, |name| {
        catalog.workflows.iter().any(|info| info.name == name)
    });
    let candidates: Vec<ShardObservation<Vec<autumn_harvest_sqlite::CanaryCandidate>>> =
        super::fanout::observe_read(state, |_| FileRead::CanaryCandidates {
            workflow_name: options.workflow_name.clone(),
            queue_name: options.queue_name.clone(),
            skipped: skipped.clone(),
            limit: sample_size.saturating_add(1),
        })
        .await;
    let mut rows = Vec::new();
    for observation in candidates {
        if let Some(error) = observation.error {
            return Err(super::HarvestSqliteError::Read(format!(
                "shard {}: {error}",
                observation.shard_id
            )));
        }
        let shard = observation.shard_id;
        rows.extend(
            observation
                .rows
                .into_iter()
                .flatten()
                .map(|row| (shard, row)),
        );
    }
    let (sample, truncated) =
        autumn_harvest::testing::select_canary_sample(rows, sample_size, |(_, row)| {
            (row.started_at, row.exec_id.as_uuid())
        });

    let mut by_shard: BTreeMap<i32, Vec<(ExecutionId, String)>> = BTreeMap::new();
    for (shard, row) in &sample {
        by_shard
            .entry(*shard)
            .or_default()
            .push((row.exec_id, row.workflow_name.clone()));
    }
    let replays: Vec<ShardObservation<Vec<CanaryResult>>> =
        super::fanout::observe_read_some(state, |shard| {
            by_shard
                .get(&shard)
                .map(|runs| FileRead::CanaryReplay { runs: runs.clone() })
        })
        .await;
    let mut reports: std::collections::HashMap<ExecutionId, autumn_harvest::testing::ReplayReport> =
        std::collections::HashMap::new();
    for observation in replays {
        if let Some(error) = observation.error {
            // A file whose owner cannot replay fails each run of it.
            for (exec, _) in by_shard.get(&observation.shard_id).into_iter().flatten() {
                let failure = autumn_harvest::testing::canary_loading_failure(*exec, &error);
                reports.insert(*exec, failure);
            }
            continue;
        }
        for (_, exec, report) in observation.rows.into_iter().flatten() {
            reports.insert(exec, report);
        }
    }
    let results = sample.into_iter().map(|(_, row)| {
        let report = reports.remove(&row.exec_id).unwrap_or_else(|| {
            autumn_harvest::testing::canary_loading_failure(row.exec_id, "the owner sent no report")
        });
        (row.workflow_name, row.exec_id, report)
    });
    Ok(autumn_harvest::testing::fold_canary_reports(
        results, truncated,
    ))
}

/// Replay each run of `runs` in the file `handle`, for the canary.
///
/// The owner of the file runs it, so the history stays in its process. A
/// run whose history cannot load fails its own report only, as on Postgres.
///
/// # Errors
///
/// Returns the error of the replay settings read or of the history read.
pub(super) async fn replay_canary_runs(
    handle: &HarvestSqlite,
    runs: Vec<(ExecutionId, String)>,
) -> Result<Vec<CanaryResult>, super::HarvestSqliteError> {
    use futures::StreamExt as _;

    let catalog = handle.catalog();
    let (history_policy, _) = replay_settings(handle).await?;
    let mut replayer = autumn_harvest::testing::WorkflowReplayer::new()
        .with_shared_state(catalog.state())
        .with_history_policy(history_policy);
    for info in &catalog.workflows {
        replayer = replayer.register_fn(info.name.to_owned(), info.handler);
    }
    let inputs = handle
        .read(move |reader| {
            Ok(runs
                .into_iter()
                .map(|(exec, name)| (exec, name, reader.replay_input(exec)))
                .collect::<Vec<_>>())
        })
        .await?;
    let replayer = &replayer;
    Ok(futures::stream::iter(inputs)
        .map(|(exec, name, replay)| async move {
            let report = match replay {
                Ok(replay) => {
                    let workflow_id = replay.workflow_id().to_owned();
                    let events = replay.history().to_vec();
                    let headers = replay.context_headers().cloned();
                    let snapshot = snapshot(exec, workflow_id, &replay, headers, events);
                    replayer.replay_canary_snapshot(snapshot).await
                }
                Err(error) => autumn_harvest::testing::canary_loading_failure(exec, error),
            };
            (name, exec, report)
        })
        .buffered(CANARY_CONCURRENCY)
        .collect::<Vec<_>>()
        .await)
}

/// The route template of the diagnosis, for its decode audit row.
const DIAGNOSIS_ROUTE: &str = "POST /workflows/{id}/replay-diagnosis";

/// The history that a diagnosis replays, decoded from `stored`, as on
/// Postgres.
///
/// Each offloaded payload is first read back from the payload store, as the
/// Postgres `load_history_inflated` reads it. That read is no decode, so it
/// runs with the gate open or closed. A replay then never reads a reference
/// in place of its payload.
///
/// With the read-path gate open, the codecs of the runtime decode it, as a
/// drive does. The read then writes its audit row. With the gate closed,
/// only the identity codec decodes. A history under another codec is then
/// the Postgres `410`, so no ciphertext reaches a verdict.
async fn diagnosis_history(
    state: &ApiState,
    headers: &HeaderMap,
    exec: ExecutionId,
    stored: &[WorkflowEvent],
    read: DiagnosisRead<'_>,
) -> Result<Vec<WorkflowEvent>, AutumnError> {
    let DiagnosisRead { offloader, decoder } = read;
    let inflated = inflate_history(offloader, stored)
        .await
        .map_err(crate::api::map_error)?;
    let Some(codecs) = decoder else {
        return decode_all(&PayloadCodecs::default(), inflated).map_err(|error| match error {
            HarvestError::UnknownPayloadCodec { .. } => {
                crate::api::map_error(HarvestError::HistoryUnavailable {
                    exec_id: exec,
                    reason: "payload decoding is required to diagnose this execution; \
                             enable decode-on-read (admin)"
                        .to_string(),
                })
            }
            error => crate::api::map_error(error),
        });
    };
    let events = decode_all(&codecs, inflated).map_err(crate::api::map_error)?;
    // The count comes from a lossy pass over the stored values. It never
    // feeds the replay.
    let mut outcome = LossyDecodeOutcome::default();
    for event in stored {
        if let Ok(mut value) = serde_json::to_value(event) {
            outcome = outcome.merged(codecs.decode_value_lossy(&mut value));
        }
    }
    super::decode::audit_decoded(state, headers, exec, DIAGNOSIS_ROUTE, outcome).await;
    Ok(events)
}

/// The payload store and the decode gate of one diagnosis read.
struct DiagnosisRead<'a> {
    /// The payload store of the driver. `None` leaves each reference as it
    /// is, as the Postgres load with no offloader does.
    offloader: Option<&'a autumn_harvest::payload_store::PayloadOffloader>,
    /// The codecs of the read-path gate, or `None` when the gate is closed.
    decoder: Option<PayloadCodecs>,
}

/// The value of each event of `stored`, with each offloaded payload read
/// back from `offloader`. With no store, each value is the stored value.
async fn inflate_history(
    offloader: Option<&autumn_harvest::payload_store::PayloadOffloader>,
    stored: &[WorkflowEvent],
) -> Result<Vec<serde_json::Value>, HarvestError> {
    let mut values = Vec::with_capacity(stored.len());
    for event in stored {
        let mut value = serde_json::to_value(event)?;
        if let Some(offloader) = offloader {
            offloader.inflate_event_value(&mut value).await?;
        }
        values.push(value);
    }
    Ok(values)
}

/// Decode each event value with `codecs`. The first failure ends it.
fn decode_all(
    codecs: &PayloadCodecs,
    values: Vec<serde_json::Value>,
) -> Result<Vec<WorkflowEvent>, HarvestError> {
    values
        .into_iter()
        .map(|value| codecs.decode_event(value))
        .collect()
}

fn snapshot(
    exec: ExecutionId,
    workflow_id: String,
    replay: &autumn_harvest_sqlite::ReplayInput,
    context_headers: Option<std::collections::HashMap<String, String>>,
    events: Vec<WorkflowEvent>,
) -> autumn_harvest::testing::HistorySnapshot {
    let (execution_timeout, deadline_at) = replay.deadline();
    autumn_harvest::testing::HistorySnapshot {
        workflow_name: replay.workflow_name().to_owned(),
        execution_id: exec,
        parent_execution_id: replay.parent(),
        execution_timeout,
        deadline_at,
        events,
        context_headers,
        start_provenance: None,
        workflow_id: Some(workflow_id),
        queue_name: Some(replay.queue_name().to_owned()),
    }
}
