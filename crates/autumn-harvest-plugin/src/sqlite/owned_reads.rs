//! The read-only front op of the fleet reads that reach a slot of another
//! host.
//!
//! A Postgres read that spans the shards reads every shard, whatever node
//! serves it. Each host of a slot fleet keeps its slot files on its own
//! volume. So a fleet read sends one [`ReadFile`] op for each slot of
//! another host through the inbox, and the owner of the slot answers it:
//!
//! ```text
//! read on host a ──► slot of host a ──► apply ReadFile on the local driver
//!               └──► slot of host b ──► inbox ──► owner b applies ReadFile
//!                                                 └─► rows back as JSON
//! ```
//!
//! One op type carries each kind of read, so the front op list grows by
//! one entry only. Each [`FileRead`] names one reader query. The op answers
//! the rows of the query as JSON values, and the caller decodes them into
//! the row type of the query. A file that the owner does not hold answers
//! no row, as a slot with no file holds no row.
//!
//! The owner applies the read with its own registry and its own codecs.
//! Each host of one fleet runs the same app, so the answer is the answer of
//! a local read.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::front::Forward;
use super::{HarvestSqlite, HarvestSqliteError};

/// One reader query of a fleet read.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FileRead {
    /// One page of the run list. Rows: one `ExecutionPage`.
    List(autumn_harvest_sqlite::ExecutionFilter),
    /// The open runs with no progress. Rows: `StalledRun`.
    Stalled(autumn_harvest_sqlite::StalledQuery),
    /// The live runs with a large history. Rows: `BloatRun`.
    Bloat(autumn_harvest_sqlite::BloatQuery),
    /// The schedules of the file, with their ids, their last backfills and
    /// up to `recent_decisions` of the newest decisions of each. Rows: one
    /// [`ScheduleFile`].
    Schedules {
        /// The newest decisions of each schedule to read. `0` reads none.
        recent_decisions: u32,
    },
    /// The schedule overrides. Rows: `ScheduleOverrideRow`.
    ScheduleOverrides,
    /// The usage groups of a window. Rows: `UsageRow`.
    Usage(autumn_harvest_sqlite::UsageQuery),
    /// The codec rotation progress against the pinned active key. Rows: one
    /// `ShardRotationProgress`.
    CodecRotation {
        /// The active key id that the route pinned.
        active_key_id: String,
    },
    /// The dead-letter aggregate of a query. Rows: one
    /// `DlqAggregatePartial`.
    DeadLetterAggregate(autumn_harvest::dlq_model::DlqAggregateParams),
    /// The activity holds. Rows: `PausedActivity`.
    PausedActivities,
    /// The stored external handoffs of a filter. Rows: `ExternalHandoff`.
    ExternalHandoffs(autumn_harvest_sqlite::ExternalHandoffFilter),
    /// The fairness weights of a queue. Rows: one `Vec<FairnessWeight>`.
    FairnessWeights {
        /// The queue.
        queue_name: String,
    },
    /// The version markers of a gate. Rows: one list of `VersionMarkerRow`,
    /// so the report groups the markers of one file together.
    VersionMarkers {
        /// Only the markers of this workflow.
        workflow_name: Option<String>,
        /// Only the markers of this change.
        change_id: Option<String>,
    },
    /// The markers of a change, and the runs of the workflow with no
    /// marker of it. Rows: one `(Vec<VersionMarkerRow>, Vec<RunStartRow>)`.
    /// With no workflow, the second list is empty.
    MarkersAndPreGate {
        /// Only the markers of this workflow.
        workflow_name: Option<String>,
        /// The change.
        change_id: String,
    },
    /// The dead letters of the Vantage page, with the run of each, and the
    /// count of the selection. Rows: one [`UiDeadLetters`].
    UiDeadLetters {
        /// The rows to read.
        selection: autumn_harvest_sqlite::DeadLetterSelection,
        /// The rows to read, at most.
        limit: i64,
    },
    /// The runs of a schedule and their counts by state. Rows: one
    /// `(Vec<ScheduleRun>, Vec<ScheduleRunCount>)`.
    ScheduleRuns {
        /// The workflow or DAG name of the schedule.
        name: String,
        /// The page of runs.
        filter: autumn_harvest_sqlite::ScheduleRunFilter,
        /// The start of the count window.
        since: Option<jiff::Timestamp>,
        /// The end of the count window.
        until: Option<jiff::Timestamp>,
    },
    /// One calendar. Rows: one `Option<CalendarDetail>`.
    Calendar {
        /// The calendar name.
        name: String,
    },
    /// The counts of one file that the status report reads. Rows: one
    /// `StatusCounts`.
    StatusCounts {
        /// The time of the report.
        now: jiff::Timestamp,
        /// The stalled query with the default filter.
        stalled: autumn_harvest_sqlite::StalledQuery,
        /// The highest stalled count that the read counts to.
        cap: i64,
    },
    /// What the shard health report reads of one file. Rows: one
    /// `ShardHealthRead`.
    ShardHealth {
        /// The time of the report.
        now: jiff::Timestamp,
    },
    /// What the queue coverage report reads of one file. Rows: one
    /// `QueueCoverageRead`.
    QueueCoverage {
        /// The time of the report.
        now: jiff::Timestamp,
        /// Only this queue.
        filter: Option<String>,
    },
    /// The running runs that the replay canary can sample, with no history.
    /// Rows: one `Vec<CanaryCandidate>`.
    CanaryCandidates {
        /// Only this workflow.
        workflow_name: Option<String>,
        /// Only this queue.
        queue_name: Option<String>,
        /// The workflow names that the canary skips.
        skipped: Vec<String>,
        /// The most candidates to read.
        limit: usize,
    },
    /// Replay the sampled runs of the file, with their workflow names.
    /// Rows: one `Vec<CanaryResult>`.
    CanaryReplay {
        /// Each run and its workflow name.
        runs: Vec<(autumn_harvest::ExecutionId, String)>,
    },
    /// The candidates of a batch history export. Rows: one
    /// `Vec<HistoryExportRow>`.
    HistoryExportRows {
        /// The filters of the export.
        filter: autumn_harvest_sqlite::HistoryExportFilter,
    },
    /// The candidates of a sample history export. Rows: one
    /// `Vec<HistorySampleRow>`.
    HistorySampleRows {
        /// The filters of the sample.
        filter: autumn_harvest_sqlite::HistorySampleFilter,
    },
    /// The stored history of one export candidate. Rows: one
    /// `CandidateHistory`. A history over [`MAX_FORWARDED_HISTORY_BYTES`]
    /// answers as a failed load, so one answer stays bounded.
    HistoryLoad {
        /// The run.
        exec: autumn_harvest::ExecutionId,
    },
    /// No read. The owner of the slot answers it at once, so the answer
    /// tells that the owner host drains its inbox. Rows: none.
    Ping,
    /// The open runs of each workflow type. Rows: `OpenRunCount`.
    OpenRunsByWorkflow {
        /// Only this workflow type.
        workflow_type: Option<String>,
        /// The sample ids of each type, at most.
        sample_cap: usize,
    },
}

/// The counts of one file, as [`FileRead::StatusCounts`] reads them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusCounts {
    /// The market key of the file.
    pub key: String,
    /// The dead letters of the file.
    pub dlq_total: i64,
    /// The age of the newest dead letter, in seconds.
    pub dlq_newest_age_secs: Option<i64>,
    /// The stalled runs, up to the cap.
    pub stalled_count: i64,
    /// The claimable `PENDING` tasks of each queue.
    pub claimable: Vec<(String, i64)>,
    /// The tasks that wait in the task market.
    pub remote: Vec<autumn_harvest_sqlite::RemoteTaskRow>,
}

/// The read of one file, as [`FileRead::ShardHealth`] reads it. Each part
/// keeps its own error, so one failed part degrades one block of the row.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardHealthRead {
    /// The market key of the file.
    pub key: String,
    /// The schema tables that the file lacks.
    pub missing_tables: Result<Vec<String>, String>,
    /// The claimable `PENDING` tasks of each queue.
    pub claimable: Result<Vec<(String, i64)>, String>,
    /// The schedules of the file.
    pub schedules: Result<Vec<autumn_harvest_sqlite::ScheduleSummary>, String>,
    /// The dead letters of the file.
    pub dead_letters: Result<i64, String>,
    /// The tasks that wait in the task market.
    pub remote: Result<Vec<autumn_harvest_sqlite::RemoteTaskRow>, String>,
}

/// The read of one file, as [`FileRead::QueueCoverage`] reads it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueCoverageRead {
    /// The market key of the file.
    pub key: String,
    /// The `PENDING` tasks of each queue.
    pub demand: Vec<autumn_harvest_sqlite::QueueDemand>,
    /// The tasks that wait in the task market.
    pub remote: Vec<autumn_harvest_sqlite::RemoteTaskRow>,
    /// The paused queues of the file.
    pub paused: std::collections::BTreeSet<String>,
}

/// The schedules of one file, as [`FileRead::Schedules`] reads them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleFile {
    /// Each schedule row.
    pub schedules: Vec<autumn_harvest_sqlite::ScheduleSummary>,
    /// The id of each row of `schedules`, as the driver of the file names
    /// it. A slot file names its slot in the id.
    pub ids: Vec<uuid::Uuid>,
    /// The slot that the schedule ids of the file name, if any.
    pub slot: Option<autumn_harvest::types::ShardId>,
    /// The last backfill of each schedule.
    pub backfills: Vec<autumn_harvest_sqlite::BackfillLog>,
    /// The newest decisions of each row of `schedules`.
    pub decisions: Vec<Vec<autumn_harvest_sqlite::ScheduleDecision>>,
}

/// The dead letters of one file, as [`FileRead::UiDeadLetters`] reads
/// them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UiDeadLetters {
    /// Each dead letter, with the workflow name and the last events of its
    /// run.
    pub rows: Vec<super::ui_pages::UiDeadLetter>,
    /// The rows of the file that the selection matches.
    pub count: u64,
}

/// The read of one [`FileRead`] on one file, as a read-only front op.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadFile {
    /// The query.
    pub(super) read: FileRead,
}

impl From<FileRead> for ReadFile {
    fn from(read: FileRead) -> Self {
        Self { read }
    }
}

/// The rows `rows` as JSON values.
/// The largest history, in JSON bytes, that one export load sends through
/// the inbox of the control database.
///
/// The control database holds the answer until the reader takes it, and a
/// write to it wakes every process. So one load never sends more than this.
/// The default document cap of an export is 10 MiB, so a load of a usual
/// export never reaches it.
pub(super) const MAX_FORWARDED_HISTORY_BYTES: usize = 16 * 1024 * 1024;

/// The answer of a history export read or a replay canary read.
async fn export_read(
    file: &HarvestSqlite,
    read: FileRead,
) -> Result<Vec<Value>, HarvestSqliteError> {
    match read {
        FileRead::HistoryExportRows { filter } => values(vec![
            file.read(move |reader| reader.history_export_rows(&filter))
                .await?,
        ]),
        FileRead::HistorySampleRows { filter } => values(vec![
            file.read(move |reader| reader.history_sample_rows(&filter))
                .await?,
        ]),
        FileRead::HistoryLoad { exec } => history_load(file, exec).await,
        FileRead::CanaryCandidates {
            workflow_name,
            queue_name,
            skipped,
            limit,
        } => values(vec![
            file.read(move |reader| {
                reader.canary_candidates(
                    workflow_name.as_deref(),
                    queue_name.as_deref(),
                    &skipped,
                    limit,
                )
            })
            .await?,
        ]),
        FileRead::CanaryReplay { runs } => values(vec![
            super::version_reads::replay_canary_runs(file, runs).await?,
        ]),
        _ => Ok(Vec::new()),
    }
}

/// The answer of [`FileRead::HistoryLoad`].
async fn history_load(
    file: &HarvestSqlite,
    exec: autumn_harvest::ExecutionId,
) -> Result<Vec<Value>, HarvestSqliteError> {
    let history = file
        .read(move |reader| Ok(super::reads::load_export_candidate(reader, exec)))
        .await?;
    bounded_history(&history, MAX_FORWARDED_HISTORY_BYTES).map(|value| vec![value])
}

/// `history` as JSON, or a failed load when its JSON is over `cap` bytes.
fn bounded_history(
    history: &crate::history_bundle::CandidateHistory,
    cap: usize,
) -> Result<Value, HarvestSqliteError> {
    use crate::history_bundle::CandidateHistory;

    let encode = |history: &CandidateHistory| {
        serde_json::to_value(history).map_err(|error| HarvestSqliteError::Read(error.to_string()))
    };
    let value = encode(history)?;
    let bytes = serde_json::to_vec(&value).map_or(usize::MAX, |bytes| bytes.len());
    if bytes <= cap {
        return Ok(value);
    }
    let reason = format!(
        "the history is {bytes} bytes, over the {cap} bytes that a read through the slot \
         owner sends"
    );
    encode(&CandidateHistory::Failed(reason))
}

fn values<T: Serialize>(rows: Vec<T>) -> Result<Vec<Value>, HarvestSqliteError> {
    rows.into_iter()
        .map(|row| {
            serde_json::to_value(row).map_err(|error| HarvestSqliteError::Read(error.to_string()))
        })
        .collect()
}

impl Forward for ReadFile {
    type Output = Vec<Value>;
    const READ: bool = true;

    /// The whole answer. A read answer can hold the payloads of many runs,
    /// such as a history or a dead letter. An erasure tombstones it, so no
    /// copy of a payload stays in the inbox. See [`super::inbox`].
    const OUTPUT_PAYLOAD: &'static [&'static str] = &["/output"];

    /// The run of a history load, so an erasure of that run finds the row.
    fn exec(&self) -> Option<autumn_harvest::ExecutionId> {
        match &self.read {
            FileRead::HistoryLoad { exec } => Some(*exec),
            _ => None,
        }
    }

    /// A missing slot file holds no row.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        match self.read {
            FileRead::List(filter) => values(vec![file.list(filter).await?]),
            FileRead::Stalled(query) => values(file.stalled(query).await?),
            FileRead::Bloat(query) => values(file.history_bloat(query).await?),
            FileRead::Ping => Ok(Vec::new()),
            read @ (FileRead::HistoryExportRows { .. }
            | FileRead::HistorySampleRows { .. }
            | FileRead::HistoryLoad { .. }
            | FileRead::CanaryCandidates { .. }
            | FileRead::CanaryReplay { .. }) => export_read(file, read).await,
            FileRead::Schedules { recent_decisions } => schedules_of(file, recent_decisions).await,
            FileRead::QueueCoverage { now, filter } => queue_coverage_of(file, now, filter).await,
            FileRead::ShardHealth { now } => shard_health_of(file, now).await,
            FileRead::StatusCounts { now, stalled, cap } => {
                status_counts_of(file, now, stalled, cap).await
            }
            FileRead::ScheduleRuns {
                name,
                filter,
                since,
                until,
            } => values(vec![
                file.read(move |reader| {
                    let runs = reader.schedule_runs(&name, &filter)?;
                    let summary = reader.schedule_run_summary(&name, since, until)?;
                    Ok((runs, summary))
                })
                .await?,
            ]),
            FileRead::Calendar { name } => {
                values(vec![file.read(move |reader| reader.calendar(&name)).await?])
            }
            FileRead::UiDeadLetters { selection, limit } => values(vec![
                file.read(move |reader| {
                    super::ui_pages::ui_dead_letters(reader, &selection, limit)
                })
                .await?,
            ]),
            FileRead::ScheduleOverrides => values(
                file.read(autumn_harvest_sqlite::SqliteReader::schedule_overrides)
                    .await?,
            ),
            FileRead::Usage(query) => values(file.read(move |reader| reader.usage(&query)).await?),
            FileRead::CodecRotation { active_key_id } => {
                let progress = file
                    .run(move |runtime| runtime.codec_rotation_progress_against(&active_key_id))
                    .await??;
                values(vec![progress])
            }
            FileRead::DeadLetterAggregate(params) => values(vec![
                file.read(move |reader| reader.aggregate_dead_letters(&params))
                    .await?,
            ]),
            FileRead::PausedActivities => values(
                file.read(autumn_harvest_sqlite::SqliteReader::list_paused_activities)
                    .await?,
            ),
            FileRead::ExternalHandoffs(filter) => values(
                file.read(move |reader| reader.stored_external_handoffs(&filter))
                    .await?,
            ),
            FileRead::FairnessWeights { queue_name } => {
                values(vec![file.list_fairness_weights(&queue_name).await?])
            }
            FileRead::VersionMarkers {
                workflow_name,
                change_id,
            } => values(vec![
                file.read(move |reader| {
                    reader.version_markers(workflow_name.as_deref(), change_id.as_deref())
                })
                .await?,
            ]),
            FileRead::MarkersAndPreGate {
                workflow_name,
                change_id,
            } => values(vec![
                file.read(move |reader| {
                    let markers =
                        reader.version_markers(workflow_name.as_deref(), Some(&change_id))?;
                    let pre_gate = match workflow_name.as_deref() {
                        Some(name) => reader.runs_without_marker(name, &change_id)?,
                        None => Vec::new(),
                    };
                    Ok((markers, pre_gate))
                })
                .await?,
            ]),
            FileRead::OpenRunsByWorkflow {
                workflow_type,
                sample_cap,
            } => values(
                file.read(move |reader| {
                    reader.open_runs_by_workflow(workflow_type.as_deref(), sample_cap)
                })
                .await?,
            ),
        }
    }
}

/// The answer of [`FileRead::Schedules`].
async fn schedules_of(
    file: &HarvestSqlite,
    recent_decisions: u32,
) -> Result<Vec<Value>, HarvestSqliteError> {
    let (schedules, backfills, decisions) = file
        .read(move |reader| {
            let schedules = reader.list_schedules()?;
            let backfills = reader.last_backfills()?;
            let mut decisions = Vec::new();
            if recent_decisions > 0 {
                for row in &schedules {
                    let filter = autumn_harvest_sqlite::DecisionFilter::new()
                        .schedule_name(row.workflow_name.clone())
                        .limit(recent_decisions);
                    decisions.push(reader.list_schedule_decisions(&filter)?);
                }
            }
            Ok((schedules, backfills, decisions))
        })
        .await?;
    let ids = schedules
        .iter()
        .map(|row| file.schedule_id(&row.workflow_name))
        .collect();
    values(vec![ScheduleFile {
        schedules,
        ids,
        slot: file.schedule_slot(),
        backfills,
        decisions,
    }])
}

/// The answer of [`FileRead::QueueCoverage`].
async fn queue_coverage_of(
    file: &HarvestSqlite,
    now: jiff::Timestamp,
    filter: Option<String>,
) -> Result<Vec<Value>, HarvestSqliteError> {
    let key = super::market::claim_state::key_of(file);
    let read = file
        .read(move |reader| {
            Ok(QueueCoverageRead {
                key,
                demand: reader.pending_queue_demand(filter.as_deref())?,
                remote: reader.remote_tasks(now)?,
                paused: reader
                    .list_paused_queues()?
                    .into_iter()
                    .map(|row| row.queue_name)
                    .collect(),
            })
        })
        .await?;
    values(vec![read])
}

/// The answer of [`FileRead::ShardHealth`].
async fn shard_health_of(
    file: &HarvestSqlite,
    now: jiff::Timestamp,
) -> Result<Vec<Value>, HarvestSqliteError> {
    let key = super::market::claim_state::key_of(file);
    let text = |error: autumn_harvest_sqlite::SqliteError| error.to_string();
    let read = file
        .read(move |reader| {
            Ok(ShardHealthRead {
                key,
                missing_tables: reader.missing_schema_tables().map_err(text),
                claimable: reader.claimable_pending_by_queue(now).map_err(text),
                schedules: reader.list_schedules().map_err(text),
                dead_letters: reader.dead_letter_count().map_err(text),
                remote: reader.remote_tasks(now).map_err(text),
            })
        })
        .await?;
    values(vec![read])
}

/// The answer of [`FileRead::StatusCounts`].
async fn status_counts_of(
    file: &HarvestSqlite,
    now: jiff::Timestamp,
    stalled: autumn_harvest_sqlite::StalledQuery,
    cap: i64,
) -> Result<Vec<Value>, HarvestSqliteError> {
    let key = super::market::claim_state::key_of(file);
    let counts = file
        .read(move |reader| {
            Ok(StatusCounts {
                key,
                dlq_total: reader.dead_letter_count()?,
                dlq_newest_age_secs: reader.dead_letter_newest_age_secs(now)?,
                stalled_count: reader.count_stalled(&stalled, cap)?,
                claimable: reader.claimable_pending_by_queue(now)?,
                remote: reader.remote_tasks(now)?,
            })
        })
        .await?;
    values(vec![counts])
}

/// The one answer of `read` on `file`, decoded into `T`.
///
/// A local file applies the read on its driver. A front handle sends it to
/// the driver of the file, on this host or on another one. So a route of
/// one file reads a slot of another host as it reads a local slot.
///
/// # Errors
///
/// Returns the error of the read, or of an answer that does not decode.
pub(super) async fn read_one<T: serde::de::DeserializeOwned>(
    file: &HarvestSqlite,
    read: FileRead,
) -> Result<T, HarvestSqliteError> {
    read_maybe(file, read)
        .await?
        .ok_or_else(|| HarvestSqliteError::Read("the file of the read is missing".to_owned()))
}

/// The answer of `read` on `file`.
///
/// The front handle of a file of another host sends the read to its owner.
/// Any other file is on this volume, so the read reads it here, also when
/// no driver runs it. So a drained process still reads its own files.
///
/// # Errors
///
/// Returns the error of the read.
pub(super) async fn read_values(
    file: &HarvestSqlite,
    read: FileRead,
) -> Result<Vec<Value>, HarvestSqliteError> {
    let op = ReadFile::from(read);
    if file.is_of_another_host() {
        file.forward(op).await
    } else {
        op.apply(file).await
    }
}

/// As [`read_one`], with `None` for a slot with no file.
///
/// # Errors
///
/// As [`read_one`], except for a missing file.
pub(super) async fn read_maybe<T: serde::de::DeserializeOwned>(
    file: &HarvestSqlite,
    read: FileRead,
) -> Result<Option<T>, HarvestSqliteError> {
    let rows = read_values(file, read).await?;
    rows.into_iter()
        .next()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| {
            HarvestSqliteError::Read(format!("the answer of the owner does not decode: {error}"))
        })
}

/// The schedules of `file`, with the ids that its driver names.
///
/// # Errors
///
/// As [`read_one`].
pub(super) async fn schedule_file(
    file: &HarvestSqlite,
) -> Result<ScheduleFile, HarvestSqliteError> {
    read_one(
        file,
        FileRead::Schedules {
            recent_decisions: 0,
        },
    )
    .await
}

impl ScheduleFile {
    /// The row of the schedule `id`, if the file holds it.
    pub(super) fn find(&self, id: uuid::Uuid) -> Option<&autumn_harvest_sqlite::ScheduleSummary> {
        self.ids
            .iter()
            .position(|known| *known == id)
            .and_then(|index| self.schedules.get(index))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history_bundle::CandidateHistory;

    /// A history over the cap answers as a failed load that names its size.
    /// A history under the cap answers whole.
    #[test]
    fn a_history_over_the_cap_answers_as_a_failed_load() {
        let history = || CandidateHistory::Loaded {
            events: Vec::new(),
            execution_timeout: None,
            deadline_at: None,
        };
        let whole = bounded_history(&history(), 1024).unwrap();
        assert!(whole.get("Loaded").is_some(), "{whole}");

        let failed = bounded_history(&history(), 4).unwrap();
        let reason = failed["Failed"].as_str().unwrap_or_default();
        assert!(reason.contains("over the 4 bytes"), "{failed}");
    }
}
