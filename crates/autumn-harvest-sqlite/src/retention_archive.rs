//! The history archiver of retention.
//!
//! A purge with an archiver ships each run to cold storage before it
//! removes it, as the Postgres retention tick does. Without it, retention
//! would remove the last copy of a run that the host asked to keep.
//!
//! The archive is async, and the runtime is synchronous. So the work splits
//! into three steps:
//!
//! - [`SqliteRuntime::select_archive_batch`] reads a batch of candidates
//!   with their stored histories.
//! - [`ArchiveBatch::archive`] ships each document. It holds no
//!   connection, so a host can run it off the task that drives the file.
//! - [`SqliteRuntime::commit_archive_batch`] removes the archived runs that
//!   are still candidates.
//!
//! [`purge_with_archiver`] runs the three steps in turn.
//!
//! The order is inflate, archive, delete, release, as on Postgres. Each
//! document keeps the stored form of each payload, so a codec keeps it
//! ciphertext. An offloaded payload is inflated first, because the release
//! deletes its blob. A dry run archives nothing.
//!
//! The commit checks each run again. A hold, a recorded fork or a redrive
//! can land while the archive runs. The run then stays, and its archived
//! copy only leaks a cold-storage copy, as on Postgres.

use std::time::Duration;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::history_export::HistoryExportRun;
use autumn_harvest::payload_store::PayloadOffloader;
use autumn_harvest::retention::{HistoryArchiver, SummaryPolicy};
use jiff::Timestamp;
use rusqlite::{Connection, TransactionBehavior};

use crate::error::SqliteResult;
use crate::query::ReplayInput;
use crate::retention::{
    Position, PurgeCursor, PurgePolicy, PurgeReport, ScopeKey, candidates, cap_runs, delete_runs,
    named, scopes, unpinned,
};
use crate::{ExecutionId, SqliteRuntime};

/// The most runs of one archive batch.
///
/// A batch holds the history of each run in memory until its archive. A
/// smaller batch than [`PURGE_BATCH`](crate::PURGE_BATCH) bounds that
/// memory. A smaller [`PurgePolicy::batch_size()`] bounds it further.
pub const ARCHIVE_BATCH: u32 = 32;

/// Whether the run `?1` is still a retention candidate at the commit.
///
/// It is terminal, it closed before the cutoff `?2`, and no hold is active
/// at the purge time `?3`. The commit checks the fork pin on its own.
const STILL_CANDIDATE: &str = "\
    SELECT EXISTS (SELECT 1 FROM harvest_executions \
     WHERE exec_id = ?1 \
       AND closed_at IS NOT NULL AND closed_at < ?2 \
       AND state IN ('COMPLETED', 'FAILED', 'CANCELLED', 'TERMINATED', \
                     'TIMED_OUT', 'CONTINUED_AS_NEW') \
       AND NOT (legal_hold_set_at IS NOT NULL \
                AND (legal_hold_until IS NULL OR legal_hold_until > ?3)))";

/// One run of a batch, with what its document needs.
#[derive(Debug)]
struct ArchiveRun {
    /// The stored id of the run.
    id: String,
    workflow_name: String,
    /// The document fields, and the stored history. The archive takes
    /// them, so a shipped history leaves memory.
    document: Option<(HistoryExportRun, Vec<WorkflowEvent>)>,
    /// The tenant of the run, which the archive keeps.
    tenant: Option<String>,
}

/// One batch of retention candidates and their stored histories.
///
/// [`SqliteRuntime::select_archive_batch`] reads it,
/// [`archive`](Self::archive) ships it and
/// [`SqliteRuntime::commit_archive_batch`] removes what it shipped.
#[derive(Debug)]
pub struct ArchiveBatch {
    key: ScopeKey,
    /// The cutoff of the scope, in epoch microseconds.
    cutoff: i64,
    /// The purge time, in epoch microseconds.
    now_micros: i64,
    dry_run: bool,
    summary: Option<SummaryPolicy>,
    /// Where the read started.
    from: Position,
    /// The last row that the read saw.
    last: Position,
    /// The candidate rows that the read saw, kept or not.
    read: u64,
    /// The runs, oldest first. A run that an open recorded fork reads is
    /// left out.
    runs: Vec<ArchiveRun>,
    /// How many runs, from the first, the archiver accepted.
    archived: usize,
    /// `true` when an archive failed or timed out.
    failed: bool,
}

impl ArchiveBatch {
    /// The runs of the batch, oldest first.
    #[must_use]
    pub fn executions(&self) -> Vec<ExecutionId> {
        self.runs
            .iter()
            .filter_map(|run| run.id.parse().ok())
            .collect()
    }

    /// Whether an archive of this batch failed or timed out.
    #[must_use]
    pub const fn failed(&self) -> bool {
        self.failed
    }

    /// Stamp `tenant` on the document of each run that has no tenant.
    ///
    /// A host that keeps one file for each tenant calls it with the tenant
    /// of the file. A run of that file that no verified caller started then
    /// keeps the tenant of its file. A run keeps its own tenant.
    pub fn set_file_tenant(&mut self, tenant: &str) {
        for run in &mut self.runs {
            run.tenant.get_or_insert_with(|| tenant.to_owned());
        }
    }

    /// Ship the document of each run to `archiver`, oldest first.
    ///
    /// Each document is the export of the stored history, as the Postgres
    /// tick builds it. With `offloader`, each offloaded payload is inflated
    /// first. A codec envelope stays an envelope. `timeout` bounds each
    /// archive.
    ///
    /// The first failure stops the batch, as on Postgres. A failed inflate,
    /// a failed archive and a timeout each count. The commit then keeps the
    /// failed run and each run after it. A dry run ships nothing.
    pub async fn archive(
        &mut self,
        offloader: Option<&PayloadOffloader>,
        archiver: &dyn HistoryArchiver,
        timeout: Duration,
    ) {
        if self.dry_run {
            return;
        }
        while self.archived < self.runs.len() && !self.failed {
            let run = &mut self.runs[self.archived];
            match ship(run, offloader, archiver, timeout).await {
                Ok(()) => self.archived += 1,
                Err(reason) => {
                    tracing::error!(
                        execution_id = %run.id,
                        %reason,
                        "harvest-sqlite pre-retention archival failed; skipping deletion"
                    );
                    self.failed = true;
                }
            }
        }
    }
}

/// Build the document of `run` and ship it under `timeout`.
async fn ship(
    run: &mut ArchiveRun,
    offloader: Option<&PayloadOffloader>,
    archiver: &dyn HistoryArchiver,
    timeout: Duration,
) -> Result<(), String> {
    let Some((export, events)) = run.document.take() else {
        return Err("the history of the run could not be read".to_owned());
    };
    let events = match offloader {
        Some(offloader) => inflate(offloader, events).await?,
        None => events,
    };
    let document = export
        .archive_document(events, run.tenant.clone())
        .map_err(|e| e.to_string())?;
    match tokio::time::timeout(timeout, archiver.archive(&document)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err(format!(
            "the archiver timed out after {} s",
            timeout.as_secs()
        )),
    }
}

/// Replace each offloaded payload of `events` with its stored bytes.
async fn inflate(
    offloader: &PayloadOffloader,
    events: Vec<WorkflowEvent>,
) -> Result<Vec<WorkflowEvent>, String> {
    let mut inflated = Vec::with_capacity(events.len());
    for event in events {
        let mut value = serde_json::to_value(&event).map_err(|e| e.to_string())?;
        offloader
            .inflate_event_value(&mut value)
            .await
            .map_err(|e| e.to_string())?;
        inflated.push(serde_json::from_value(value).map_err(|e| e.to_string())?);
    }
    Ok(inflated)
}

/// Read the next batch of candidates of `policy` at `now_micros`.
///
/// The scopes go in the order of [`purge_with`](crate::retention::purge_with).
/// The read starts at [`PurgePolicy::resume_from`]. It returns `None` when
/// no scope has a candidate left.
pub fn select(
    conn: &Connection,
    now_micros: i64,
    policy: &PurgePolicy,
) -> SqliteResult<Option<ArchiveBatch>> {
    for pass in scopes(now_micros, policy)? {
        let limit = cap_runs(ARCHIVE_BATCH.min(pass.scope.batch), policy.max_runs);
        let rows = candidates(conn, pass.cutoff, &pass.scope, &pass.from, limit)?;
        let Some(last) = rows.last().map(|(at, id, _)| (*at, id.clone())) else {
            continue;
        };
        let runs = unpinned(conn, named(&rows))?
            .into_iter()
            .map(|(id, name)| read_run(conn, id, name))
            .collect::<SqliteResult<_>>()?;
        return Ok(Some(ArchiveBatch {
            key: pass.key,
            cutoff: pass.cutoff,
            now_micros,
            dry_run: pass.scope.dry_run,
            summary: pass.scope.summary,
            from: pass.from,
            last,
            read: rows.len() as u64,
            runs,
            archived: 0,
            failed: false,
        }));
    }
    Ok(None)
}

/// Read the document fields, the stored history and the tenant of the run
/// `id`.
///
/// An id that does not parse gets no document. Its archive then fails, so
/// the run stays.
fn read_run(conn: &Connection, id: &str, name: &str) -> SqliteResult<ArchiveRun> {
    let (document, tenant) = match id.parse::<ExecutionId>() {
        Ok(exec) => (
            Some(document(conn, exec)?),
            crate::store::run_tenant(conn, exec)?,
        ),
        Err(_) => (None, None),
    };
    Ok(ArchiveRun {
        id: id.to_owned(),
        workflow_name: name.to_owned(),
        document,
        tenant,
    })
}

/// The document fields of `exec`, and its stored history.
///
/// The fields are those of the history export of this backend. The file is
/// shard 0. The drive feeds no start provenance to a run, so the document
/// carries none. It carries the queue of the run, which the drive reports. It carries the stored context headers, so
/// a replay of the archive sees the headers of the run.
fn document(
    conn: &Connection,
    exec: ExecutionId,
) -> SqliteResult<(HistoryExportRun, Vec<WorkflowEvent>)> {
    let replay = ReplayInput::load_stored(conn, exec)?;
    let (execution_timeout, deadline_at) = replay.deadline();
    let run = HistoryExportRun {
        workflow_name: replay.workflow_name().to_owned(),
        workflow_id: Some(replay.workflow_id().to_owned()),
        queue_name: Some(replay.queue_name().to_owned()),
        execution_id: exec,
        shard_id: 0,
        state: crate::store::execution_state(conn, exec)?,
        context_headers: replay
            .context_headers()
            .map(serde_json::to_value)
            .transpose()?,
        execution_timeout,
        deadline_at,
        parent_execution_id: replay.parent(),
        start_provenance: None,
    };
    Ok((run, replay.into_history()))
}

/// Remove each run of `batch` that the archiver accepted and that is still
/// a candidate, in one transaction.
///
/// A run is still a candidate when it is terminal, closed before the
/// cutoff, has no active hold and no open recorded fork reads it. A dry run
/// counts the runs and removes none.
///
/// The next cursor is past the batch. After a failed archive it is where
/// the batch started, so the next pass tries the failed run again.
pub fn commit(conn: &mut Connection, batch: ArchiveBatch) -> SqliteResult<PurgeReport> {
    let mut report = PurgeReport {
        dry_run: batch.dry_run,
        archive_failed: batch.failed,
        scanned: batch.read,
        ..PurgeReport::default()
    };
    let shipped: &[ArchiveRun] = if batch.dry_run {
        &batch.runs
    } else {
        &batch.runs[..batch.archived]
    };
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let kept = still_candidates(&tx, &batch, shipped)?;
    let removed = unpinned(&tx, kept)?;
    let count = if batch.dry_run {
        removed.len()
    } else {
        let ids: Vec<&str> = removed.iter().map(|(id, _)| *id).collect();
        let ids = serde_json::to_string(&ids)?;
        // The summary goes in before the run goes, in one transaction.
        if let Some(policy) = &batch.summary {
            report.summarized += crate::summaries::demote(&tx, &ids, policy, batch.now_micros)?;
        }
        let (count, blobs) = delete_runs(&tx, &ids)?;
        report.released_blobs = blobs;
        count
    };
    tx.commit()?;
    if count == removed.len() {
        for (_, name) in &removed {
            *report.by_workflow.entry((*name).to_owned()).or_default() += 1;
        }
    }
    report.removed = count as u64;
    let position = if batch.failed { batch.from } else { batch.last };
    report.next_cursor = Some(PurgeCursor::at(batch.key, position));
    Ok(report)
}

/// The runs of `shipped` that are still candidates of `batch`.
fn still_candidates<'a>(
    tx: &Connection,
    batch: &ArchiveBatch,
    shipped: &'a [ArchiveRun],
) -> SqliteResult<Vec<(&'a str, &'a str)>> {
    let mut check = tx.prepare_cached(STILL_CANDIDATE)?;
    let mut kept = Vec::with_capacity(shipped.len());
    for run in shipped {
        let params = rusqlite::params![run.id, batch.cutoff, batch.now_micros];
        if check.query_row(params, |row| row.get::<_, bool>(0))? {
            kept.push((run.id.as_str(), run.workflow_name.as_str()));
        }
    }
    Ok(kept)
}

/// Apply `policy`, and archive each run before its removal.
///
/// Each batch runs the three steps in turn. The released blobs of each
/// batch are then deleted from the store, as
/// [`SqliteRuntime::release_blobs`] does. A dry run archives nothing and
/// removes nothing, as [`SqliteRuntime::purge_with`] counts.
///
/// The first failed or timed-out archive stops the call. The report then
/// sets [`PurgeReport::archive_failed`], and the failed run stays.
///
/// A real call first reclaims each orphaned `DELIVERED` delivery, as
/// [`SqliteRuntime::purge_with`] does.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a read or
/// a delete fails.
pub async fn purge_with_archiver(
    runtime: &mut SqliteRuntime,
    policy: &PurgePolicy,
    archiver: &dyn HistoryArchiver,
    timeout: Duration,
) -> SqliteResult<PurgeReport> {
    purge_with_archiver_as_of(runtime, Timestamp::now(), policy, archiver, timeout).await
}

/// Like [`purge_with_archiver`], with each window counted back from `now`.
///
/// # Errors
///
/// See [`purge_with_archiver`].
#[doc(hidden)]
pub async fn purge_with_archiver_as_of(
    runtime: &mut SqliteRuntime,
    now: Timestamp,
    policy: &PurgePolicy,
    archiver: &dyn HistoryArchiver,
    timeout: Duration,
) -> SqliteResult<PurgeReport> {
    if policy.dry_run {
        return runtime.purge_with_as_of(now, policy);
    }
    let offloader = runtime.payload_offloader().cloned();
    let mut report = PurgeReport {
        complete: true,
        reclaimed_deliveries: runtime.reclaim_orphaned_deliveries()?,
        ..PurgeReport::default()
    };
    let mut cursor = policy.resume_from.clone();
    let mut budget = policy.max_batches;
    let mut runs = policy.max_runs;
    loop {
        if budget == Some(0) || runs == Some(0) {
            report.complete = false;
            report.next_cursor = cursor;
            return Ok(report);
        }
        let mut resumed = policy.clone().resume_from(cursor.clone());
        resumed.max_runs = runs;
        let Some(mut batch) = runtime.select_archive_batch_as_of(now, &resumed)? else {
            return Ok(report);
        };
        batch.archive(offloader.as_deref(), archiver, timeout).await;
        let step = runtime.commit_archive_batch(batch)?;
        runtime.release_blobs(&step.released_blobs).await?;
        report.removed += step.removed;
        report.summarized += step.summarized;
        report.scanned += step.scanned;
        if let Some(left) = &mut runs {
            *left = left.saturating_sub(step.scanned);
        }
        for (name, count) in step.by_workflow {
            *report.by_workflow.entry(name).or_default() += count;
        }
        report.released_blobs.extend(step.released_blobs);
        cursor = step.next_cursor;
        if step.archive_failed {
            report.archive_failed = true;
            report.complete = false;
            report.next_cursor = cursor;
            return Ok(report);
        }
        if let Some(left) = &mut budget {
            *left -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use super::STILL_CANDIDATE;
    use crate::schema;

    // The commit checks each archived run by its key. A scan of the run
    // table would make each commit grow with the file.
    #[test]
    fn the_commit_check_reads_one_row_by_key() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();
        let sql = STILL_CANDIDATE
            .replace("?1", "'e1'")
            .replace("?2", "0")
            .replace("?3", "0");
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let plan = stmt
            .query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan.contains("sqlite_autoindex_harvest_executions_1"),
            "{plan}"
        );
        assert!(!plan.contains("SCAN harvest_executions"), "{plan}");
    }
}
