//! Batch operations: cancel, terminate or signal each run that a filter
//! matches.
//!
//! The rules follow the Postgres `batch` module:
//!
//! - A submission stores a `Pending` job row and returns its id. A key that
//!   a job already holds returns that job, so a retry starts no second job.
//! - Each drive pass claims each open job and dispatches one chunk of
//!   [`DEFAULT_BATCH_CONCURRENCY`] targets. A large job then cannot hold the
//!   single writer. The first claim records the total.
//! - Each dispatched run goes into the processed ids of the job. A later
//!   pass skips it, whatever its state, so a reopen resumes the job.
//! - The failure of one run counts as `failed` with its reason. It does not
//!   stop the job. A job ends `Completed` when no target is left.
//!
//! One predicate builder serves the executor, the count and the sample, so
//! a preview never differs from the set that a job acts on.

use std::collections::HashSet;

use autumn_harvest::ExecutionId;
use autumn_harvest::batch::{
    BATCH_EMPTY_FILTER_ERR, BatchAction, BatchFilter, BatchJobStatus, BatchJobView,
    BatchSubmission, BatchTargetError, BatchTargetSample, DEFAULT_BATCH_CONCURRENCY, ListFilters,
};
use autumn_harvest::builder::DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES;
use rusqlite::Connection;
use serde_json::Value;
use uuid::Uuid;

use crate::batch::{self, JobRow, NewJob, Progress, States, Target};
use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;
use super::cancel_seal::CANCELLED_STATE;
use super::checks::check_depth;

/// The states that a terminate leaves out when the filter names none.
///
/// A terminate seals a live run and is a no-op on a terminal one. So it
/// leaves out only the sealed states. Postgres also leaves out the two
/// shard migration states. This backend has no such state, and the list
/// keeps them for parity.
const TERMINATE_EXCLUDED: &[&str] = &["CANCELLED", "TERMINATED", "MIGRATED", "MIGRATING"];

/// The states of a cancel or signal target when the filter names none.
const ACTIVE_STATES: &[&str] = &["RUNNING", "PAUSED"];

/// The runs that a job of `action` with `filter` acts on.
fn job_targets(
    conn: &Connection,
    action: BatchAction,
    filter: &BatchFilter,
    limit: Option<usize>,
) -> SqliteResult<Vec<Target>> {
    let active: Vec<String>;
    let states = if !filter.states.is_empty() {
        States::Only(&filter.states)
    } else if action == BatchAction::Terminate {
        States::Except(TERMINATE_EXCLUDED)
    } else {
        active = ACTIVE_STATES.iter().map(|s| (*s).to_string()).collect();
        States::Only(&active)
    };
    batch::targets(
        conn,
        states,
        filter.workflow_name.as_deref(),
        &filter.search_attrs,
        limit,
    )
}

/// The epoch-microsecond time of `rt`.
fn micros(rt: &SqliteRuntime) -> i64 {
    (rt.now_fn)().as_microsecond()
}

impl SqliteRuntime {
    /// Submit a batch job and return its id.
    ///
    /// A key that a job already holds returns the id of that job, and
    /// writes nothing. A drive pass then runs the job. See the module
    /// documentation.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::InvalidBatch`] for a `Signal` job with no signal
    ///   name, or for a filter with no criterion. The texts are the Postgres
    ///   texts.
    /// - [`SqliteError::PayloadTooLarge`] or [`SqliteError::PayloadTooDeep`]
    ///   for a signal payload over the signal caps.
    /// - [`SqliteError::PayloadTooDeep`] for a filter search attribute
    ///   nested past the depth cap. This check comes first.
    /// - A persistence error.
    pub fn submit_batch_job(&mut self, submission: &BatchSubmission) -> SqliteResult<Uuid> {
        self.submit_batch_job_as(submission, Uuid::new_v4())
    }

    /// Submit a batch job under the id `id`, and return the id of the job.
    ///
    /// Slot mode submits one job to each file under one id. So each file
    /// runs the job on its own runs, as each Postgres shard does, and a
    /// read merges the rows of one id. A file that holds `id` already, or
    /// a job of the key, returns that id and writes nothing.
    ///
    /// # Errors
    ///
    /// As [`submit_batch_job`](Self::submit_batch_job).
    pub fn submit_batch_job_as(
        &mut self,
        submission: &BatchSubmission,
        id: Uuid,
    ) -> SqliteResult<Uuid> {
        self.submit_batch_job_awaiting(submission, id, &[])
    }

    /// Submit a batch job under the id `id` that waits for the slots
    /// `awaiting`, and return the id of the job.
    ///
    /// The control file of a slot fleet takes the job first, with each slot
    /// that must take it too. [`take_batch_shards`](Self::take_batch_shards)
    /// removes a slot once it holds the job. A read merges the rows of the
    /// files. It does not call the job ended while a slot still waits, so a
    /// slot that missed the job cannot make it read `Completed`. A file that
    /// holds `id` already, or a job of the key, keeps its stored slots.
    ///
    /// # Errors
    ///
    /// As [`submit_batch_job`](Self::submit_batch_job).
    pub fn submit_batch_job_awaiting(
        &mut self,
        submission: &BatchSubmission,
        id: Uuid,
        awaiting: &[i32],
    ) -> SqliteResult<Uuid> {
        // The filter is stored as JSON, and the serializer recurses.
        for pattern in &submission.filter.search_attrs {
            check_depth("search_attribute", pattern)?;
        }
        if submission.action == BatchAction::Signal && submission.signal_name.is_none() {
            return Err(SqliteError::InvalidBatch(
                "Signal batch action requires signal_name".to_string(),
            ));
        }
        if submission.filter.is_empty() {
            return Err(SqliteError::InvalidBatch(
                BATCH_EMPTY_FILTER_ERR.to_string(),
            ));
        }
        if let Some(key) = submission.idempotency_key.as_deref()
            && let Some(existing) = batch::job_by_key(&self.conn, key)?
        {
            return existing
                .parse()
                .map_err(|_| SqliteError::corrupt("harvest_batch_jobs.id"));
        }
        if batch::job(&self.conn, &id.to_string())?.is_some() {
            return Ok(id);
        }
        // Only a signal job reads the payload, as on Postgres.
        let payload = match (&submission.action, &submission.signal_payload) {
            (BatchAction::Signal, Some(payload)) => {
                check_signal_payload(payload)?;
                Some(serde_json::to_string(payload)?)
            }
            _ => None,
        };
        let awaiting = if awaiting.is_empty() {
            None
        } else {
            Some(serde_json::to_string(awaiting)?)
        };
        batch::insert_job(
            &self.conn,
            &NewJob {
                id: &id.to_string(),
                action: submission.action.as_str(),
                filter_json: &serde_json::to_string(&submission.filter)?,
                signal_name: submission.signal_name.as_deref(),
                signal_payload_json: payload.as_deref(),
                idempotency_key: submission.idempotency_key.as_deref(),
                created_by: submission.created_by.as_deref(),
                awaiting_shards: awaiting.as_deref(),
                now: micros(self),
            },
        )?;
        Ok(id)
    }

    /// Record that the slots `taken` hold the job `id`. The job then no
    /// longer waits for them. An unknown job changes nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for an
    /// unreadable list of slots.
    pub fn take_batch_shards(&mut self, id: Uuid, taken: &[i32]) -> SqliteResult<()> {
        batch::take_awaiting_shards(&self.conn, &id.to_string(), taken)
    }

    /// The job `id` in the Postgres management view, or `None`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for an
    /// unreadable row.
    pub fn batch_job(&self, id: Uuid) -> SqliteResult<Option<BatchJobView>> {
        job_view(&self.conn, id)
    }

    /// The jobs that match `filters`, newest first.
    ///
    /// The limit is clamped to `1..=200`, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for an
    /// unreadable row.
    pub fn list_batch_jobs(&self, filters: &ListFilters) -> SqliteResult<Vec<BatchJobView>> {
        job_views(&self.conn, filters)
    }

    /// The number of runs that a job of `action` with `filter` acts on now.
    /// It writes nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn count_batch_targets(
        &self,
        action: BatchAction,
        filter: &BatchFilter,
    ) -> SqliteResult<usize> {
        Ok(job_targets(&self.conn, action, filter, None)?.len())
    }

    /// At most `limit` of the runs that a job of `action` with `filter` acts
    /// on now, in id order. It writes nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn sample_batch_targets(
        &self,
        action: BatchAction,
        filter: &BatchFilter,
        limit: usize,
    ) -> SqliteResult<Vec<BatchTargetSample>> {
        target_samples(&self.conn, action, filter, limit)
    }

    /// Dispatch one chunk of each open job. Returns `true` when a job
    /// changed.
    pub(super) fn drive_batch_jobs(&mut self) -> SqliteResult<bool> {
        let jobs = batch::open_jobs(&self.conn)?;
        let mut progressed = false;
        for job in jobs {
            progressed |= self.drive_batch_job(&job)?;
        }
        Ok(progressed)
    }

    /// Claim `job`, dispatch its next chunk and record the progress.
    /// Returns `false` when the job stays as it is.
    fn drive_batch_job(&mut self, job: &JobRow) -> SqliteResult<bool> {
        let action: BatchAction = match job.action.parse() {
            Ok(action) => action,
            Err(reason) => {
                return batch::mark_failed(&self.conn, &job.id, &reason, micros(self))
                    .map(|()| true);
            }
        };
        let filter: BatchFilter = match serde_json::from_str(&job.filter_json) {
            Ok(filter) => filter,
            Err(error) => {
                return batch::mark_failed(&self.conn, &job.id, &error.to_string(), micros(self))
                    .map(|()| true);
            }
        };
        let payload: Option<Value> = match job
            .signal_payload_json
            .as_deref()
            .map(serde_json::from_str::<Value>)
        {
            // Only a signal job reads the payload, as on Postgres. A payload
            // that does not decode leaves the job as it is. It runs after an
            // operator restores the key.
            Some(Ok(stored)) if action == BatchAction::Signal => {
                match crate::codec::decode_value(&self.conn, &stored) {
                    Ok(payload) => Some(payload),
                    Err(error) => {
                        tracing::warn!(
                            job_id = %job.id,
                            error = %error,
                            "batch signal payload could not be decoded; the job stays as it is"
                        );
                        return Ok(false);
                    }
                }
            }
            None | Some(Ok(_)) => None,
            Some(Err(error)) => {
                return batch::mark_failed(&self.conn, &job.id, &error.to_string(), micros(self))
                    .map(|()| true);
            }
        };
        let targets = job_targets(&self.conn, action, &filter, None)?;
        let total = i64::try_from(targets.len()).unwrap_or(i64::MAX);
        batch::claim(&self.conn, &job.id, total, micros(self))?;
        let processed: HashSet<String> =
            serde_json::from_str(&job.processed_ids_json).unwrap_or_default();
        let remaining: Vec<ExecutionId> = targets
            .into_iter()
            .map(|target| target.exec)
            .filter(|exec| !processed.contains(&exec.to_string()))
            .collect();
        let size = usize::try_from(DEFAULT_BATCH_CONCURRENCY.max(1)).unwrap_or(1);
        let chunk = &remaining[..remaining.len().min(size)];
        let mut progress = Progress::default();
        for target in chunk {
            match self.dispatch_batch_target(
                action,
                job.signal_name.as_deref(),
                payload.as_ref(),
                *target,
            ) {
                Ok(()) => progress.completed += 1,
                Err(reason) => {
                    progress.failed += 1;
                    progress.errors.push(BatchTargetError {
                        execution_id: target.to_string(),
                        reason,
                    });
                }
            }
            progress.dispatched.push(target.to_string());
        }
        let now = micros(self);
        let tx = self.conn.transaction()?;
        batch::record_progress(&tx, job, &progress, now)?;
        if chunk.len() == remaining.len() {
            batch::mark_completed(&tx, &job.id, now)?;
        }
        tx.commit()?;
        Ok(true)
    }

    /// Apply `action` to `target`. A failure is the reason text, as on
    /// Postgres.
    ///
    /// A cancel of a cancelled run and a terminate of a terminal run are
    /// idempotent successes, as on Postgres. This backend refuses both
    /// calls, so the batch reads that refusal as a success.
    fn dispatch_batch_target(
        &mut self,
        action: BatchAction,
        signal_name: Option<&str>,
        payload: Option<&Value>,
        target: ExecutionId,
    ) -> Result<(), String> {
        let result = match action {
            BatchAction::Cancel => match self.cancel(target, "batch cancel requested") {
                Err(SqliteError::WorkflowNotRunning { state, .. }) if state == CANCELLED_STATE => {
                    Ok(())
                }
                other => other,
            },
            BatchAction::Terminate => match self.terminate(target, "batch terminate requested") {
                Err(SqliteError::WorkflowNotRunning { .. }) => Ok(()),
                other => other,
            },
            BatchAction::Signal => {
                let Some(name) = signal_name else {
                    return Err("Signal action missing signal_name on batch job row".to_string());
                };
                self.send_signal(target, name, payload.cloned().unwrap_or(Value::Null))
            }
        };
        result.map_err(|error| error.to_string())
    }
}

/// The depth and size caps of a signal payload, checked at submission.
fn check_signal_payload(payload: &Value) -> SqliteResult<()> {
    check_depth("signal_payload", payload)?;
    let observed = serde_json::to_string(payload)?.len() as u64;
    if DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES > 0 && observed > DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES {
        return Err(SqliteError::PayloadTooLarge {
            kind: "signal_payload",
            observed_bytes: observed,
            cap_bytes: DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
        });
    }
    Ok(())
}

/// The job `id` of the file at `conn` in the Postgres management view.
fn job_view(conn: &Connection, id: Uuid) -> SqliteResult<Option<BatchJobView>> {
    batch::job(conn, &id.to_string())?
        .map(JobRow::view)
        .transpose()
}

/// The jobs of the file at `conn` that match `filters`, newest first.
fn job_views(conn: &Connection, filters: &ListFilters) -> SqliteResult<Vec<BatchJobView>> {
    batch::list_jobs(
        conn,
        filters.status.map(BatchJobStatus::as_str),
        filters.action.map(BatchAction::as_str),
        filters.limit.clamp(1, 200),
    )?
    .into_iter()
    .map(JobRow::view)
    .collect()
}

/// At most `limit` of the runs of the file at `conn` that a job acts on
/// now, in id order.
fn target_samples(
    conn: &Connection,
    action: BatchAction,
    filter: &BatchFilter,
    limit: usize,
) -> SqliteResult<Vec<BatchTargetSample>> {
    Ok(job_targets(conn, action, filter, Some(limit))?
        .into_iter()
        .map(|target| BatchTargetSample {
            execution_id: target.exec.to_string(),
            workflow_name: target.workflow_name,
            state: target.state,
        })
        .collect())
}

/// The newest jobs of the file at `conn`, with no status filter and no
/// clamp on `limit`.
fn newest_job_views(
    conn: &Connection,
    action: Option<BatchAction>,
    limit: i64,
) -> SqliteResult<Vec<BatchJobView>> {
    batch::list_jobs(conn, None, action.map(BatchAction::as_str), limit.max(1))?
        .into_iter()
        .map(JobRow::view)
        .collect()
}

/// Whether the job `id` of the file at `conn` stores `submission`: the same
/// action, filter, signal name and signal payload. A missing job does not.
fn job_matches(conn: &Connection, id: Uuid, submission: &BatchSubmission) -> SqliteResult<bool> {
    let Some(job) = batch::job(conn, &id.to_string())? else {
        return Ok(false);
    };
    let filter: Value = serde_json::from_str(&job.filter_json)?;
    if job.action != submission.action.as_str()
        || filter != serde_json::to_value(&submission.filter)?
        || job.signal_name != submission.signal_name
    {
        return Ok(false);
    }
    if submission.action != BatchAction::Signal {
        return Ok(true);
    }
    let stored = job
        .signal_payload_json
        .as_deref()
        .map(serde_json::from_str::<Value>)
        .transpose()?
        .map(|stored| crate::codec::decode_value(conn, &stored))
        .transpose()?;
    Ok(stored == submission.signal_payload)
}

impl crate::SqliteReader {
    /// At most `limit` of the newest jobs, with no status filter. A slot
    /// fleet merges the rows of one job from each file, and then filters
    /// the merged status. So `limit` is not clamped.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for an
    /// unreadable row.
    pub fn newest_batch_jobs(
        &self,
        action: Option<BatchAction>,
        limit: i64,
    ) -> SqliteResult<Vec<BatchJobView>> {
        newest_job_views(&self.conn, action, limit)
    }

    /// Whether the job `id` stores `submission`. A slot fleet repairs a
    /// file that missed a job with the stored submission only.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a decode error of the stored
    /// payload.
    pub fn batch_job_matches(&self, id: Uuid, submission: &BatchSubmission) -> SqliteResult<bool> {
        job_matches(&self.conn, id, submission)
    }

    /// Each job that still waits for a slot, with the slots that it waits
    /// for. See [`SqliteRuntime::submit_batch_job_awaiting`].
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for an
    /// unreadable list of slots.
    pub fn batch_jobs_awaiting_shards(&self) -> SqliteResult<Vec<(Uuid, Vec<i32>)>> {
        batch::jobs_awaiting_shards(&self.conn)?
            .into_iter()
            .map(|(id, shards)| {
                id.parse()
                    .map(|id| (id, shards))
                    .map_err(|_| SqliteError::corrupt("harvest_batch_jobs.id"))
            })
            .collect()
    }

    /// The job `id`, as [`SqliteRuntime::batch_job`] reads it. A process
    /// that does not drive the file reads it here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for an
    /// unreadable row.
    pub fn batch_job(&self, id: Uuid) -> SqliteResult<Option<BatchJobView>> {
        job_view(&self.conn, id)
    }

    /// The jobs that match `filters`, as [`SqliteRuntime::list_batch_jobs`]
    /// reads them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for an
    /// unreadable row.
    pub fn list_batch_jobs(&self, filters: &ListFilters) -> SqliteResult<Vec<BatchJobView>> {
        job_views(&self.conn, filters)
    }

    /// The number of runs that a job of `action` with `filter` acts on now,
    /// as [`SqliteRuntime::count_batch_targets`] counts them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn count_batch_targets(
        &self,
        action: BatchAction,
        filter: &BatchFilter,
    ) -> SqliteResult<usize> {
        Ok(job_targets(&self.conn, action, filter, None)?.len())
    }

    /// At most `limit` of the runs that a job acts on now, as
    /// [`SqliteRuntime::sample_batch_targets`] reads them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn sample_batch_targets(
        &self,
        action: BatchAction,
        filter: &BatchFilter,
        limit: usize,
    ) -> SqliteResult<Vec<BatchTargetSample>> {
        target_samples(&self.conn, action, filter, limit)
    }
}
