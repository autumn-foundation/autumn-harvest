//! The dead letter queue of the runtime, as on Postgres.
//!
//! The rules follow the Postgres `dlq` module:
//!
//! - A replay refuses a run that is not `RUNNING` with
//!   [`SqliteError::WorkflowNotRunning`]. A history cap seals its run
//!   `FAILED`, so the replay of its row is refused, as on Postgres.
//! - A redrive reopens a `FAILED` run. It appends `WorkflowRedriven`, moves
//!   the run to `RUNNING` and deletes the row, in one transaction. A live
//!   run skips and deletes the row. Another terminal state is refused, and
//!   the row stays.
//! - A bulk call acts on each row in its own transaction, so a refused row
//!   rolls back no other row.
//! - A replay or a redrive of a `CALLBACK` dead letter redrives its
//!   completion delivery instead. It never touches the run.
//!
//! The drive pass drives each `RUNNING` run. So a replay or a redrive
//! needs no task row here: the next drive resumes the run. A spread redrive
//! holds each run until its slot with the `start_at` column, as a retry
//! backoff does. A spread replay or redrive of a `CALLBACK` dead letter
//! makes its delivery due at its slot. A spread replay of an `activity`
//! dead letter makes its requeued task due at its slot.

use std::collections::HashSet;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::completion_callback::DeliveryRedriveOutcome;
use autumn_harvest::dlq_model::{
    BulkDlqFailure, BulkDlqResult, DlqAggregateParams, DlqAggregatePartial, DlqGroupDimension,
    RedriveFilter, RedriveOutcome, RedrivePlan, RedriveResult, ReplayedActivity,
    group_dead_letter_rows, is_activity_quarantine, open_dead_letter_input, redrive_plan,
    redrive_schedule, redrive_spread_window, replayed_activity,
};
use jiff::Timestamp;
use uuid::Uuid;

use crate::ExecutionId;
use crate::completion_callback as callbacks;
use crate::dead_letter::{self as stored, DeadLetter, DeadLetterSelection, ReopenWindows};
use crate::error::{SqliteError, SqliteResult};
use crate::visibility::SqliteReader;
use crate::{queue, store};

use super::SqliteRuntime;

/// The state of a live run, which a redrive skips.
const LIVE_STATES: [&str; 2] = ["RUNNING", "PAUSED"];

impl SqliteRuntime {
    /// The dead letters, newest first, at most `limit`. `owner` keeps the
    /// rows of one triage owner.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt stored value.
    pub fn list_dead_letters(
        &self,
        limit: i64,
        owner: Option<&str>,
    ) -> SqliteResult<Vec<DeadLetter>> {
        stored::list(&self.conn, limit, owner)
    }

    /// The number of dead letters in this file.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn dead_letter_count(&self) -> SqliteResult<i64> {
        stored::count(&self.conn)
    }

    /// The aggregate of the dead letters of this file, as the Postgres
    /// `aggregate_dead_letters` computes it for one shard.
    ///
    /// Merge the partials of several files with
    /// [`merge_dlq_aggregates`](autumn_harvest::dlq_model::merge_dlq_aggregates).
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt stored value.
    pub fn aggregate_dead_letters(
        &self,
        params: &DlqAggregateParams,
    ) -> SqliteResult<DlqAggregatePartial> {
        aggregate(&self.conn, params)
    }

    /// Write the dead letter `entry`, as the Postgres
    /// `dlq::dead_letter_with_codecs` does. Returns the id of the row.
    ///
    /// `entry.input` is the input as its source row stores it. The row keeps
    /// one envelope layer under the shared `dead_letter_input` rule. An input
    /// that does not decode is kept as it is.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::DeadLetterRefused`] for an entry with no run.
    /// Each task of this backend belongs to a run. Returns the codec error
    /// when the input cannot be encoded, or a persistence error.
    pub fn dead_letter(
        &mut self,
        entry: &autumn_harvest::dlq_model::NewDeadLetterEntry,
    ) -> SqliteResult<Uuid> {
        let exec = entry
            .workflow_exec_id
            .map(ExecutionId::from_uuid)
            .ok_or_else(|| {
                SqliteError::DeadLetterRefused(
                    "a dead letter on SQLite names its run: each task belongs to a run".to_owned(),
                )
            })?;
        let input =
            autumn_harvest::dlq_model::dead_letter_input(&self.payload_codecs, &entry.input)
                .map_err(crate::codec::user_error)?;
        let failed_at = (self.now_fn)().as_microsecond();
        stored::write_entry(&self.conn, exec, entry, &input, failed_at)
    }

    /// Replay the dead letter `id`, as the Postgres `replay_dead_letter`
    /// does. Returns the id of the run.
    ///
    /// The run must be `RUNNING`. The drive pass already drives it, so the
    /// replay of a `workflow` row deletes the row and schedules nothing.
    /// The replay of an `activity` row also puts its activity back on the
    /// queue, as on Postgres, and returns the id of the new task.
    ///
    /// A `CALLBACK` dead letter redrives its completion delivery instead,
    /// and returns the delivery id.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::DeadLetterNotFound`] for an unknown row,
    /// [`SqliteError::ExecutionNotFound`] when its run is gone, and
    /// [`SqliteError::WorkflowNotRunning`] for a run in another state. A
    /// `CALLBACK` row whose delivery is not `FAILED` is
    /// [`SqliteError::DeadLetterRefused`]. A refusal writes nothing.
    pub fn replay_dead_letter(&mut self, id: Uuid) -> SqliteResult<Uuid> {
        self.replay_dead_letter_at(id, None)
    }

    /// [`replay_dead_letter`](Self::replay_dead_letter) with a slot.
    ///
    /// The delivery of a `CALLBACK` row becomes due at `not_before`. So
    /// does the requeued task of an `activity` row, as on Postgres. A
    /// `workflow` row schedules nothing, because the drive pass resumes its
    /// run.
    fn replay_dead_letter_at(
        &mut self,
        id: Uuid,
        not_before: Option<Timestamp>,
    ) -> SqliteResult<Uuid> {
        let now = (self.now_fn)();
        let tx = self.conn.transaction()?;
        let row = stored::get(&tx, id)?.ok_or(SqliteError::DeadLetterNotFound(id))?;
        if is_callback(&row) {
            let delivery = redrive_callback(&tx, &row, not_before, now)?;
            tx.commit()?;
            return Ok(delivery);
        }
        let exec = run_of(&row)?;
        let run = stored::redrive_run(&tx, exec)?.ok_or(SqliteError::ExecutionNotFound(exec))?;
        if run.state != "RUNNING" {
            return Err(SqliteError::WorkflowNotRunning {
                execution_id: exec,
                state: run.state,
            });
        }
        let requeued = if is_activity(&row) {
            let activity = replayed_activity(&store::load_history(&tx, exec)?, activity_name(&row));
            requeue_activity(
                &tx,
                &row,
                exec,
                activity,
                &self.payload_codecs,
                not_before,
                now,
            )?
        } else {
            None
        };
        stored::delete(&tx, id)?;
        tx.commit()?;
        Ok(requeued.unwrap_or_else(|| exec.as_uuid()))
    }

    /// Replay the dead letters `ids`, each in its own transaction, as the
    /// Postgres `replay_dead_letter_batch` does.
    ///
    /// A missing row counts as skipped. Each other refusal goes into the
    /// failures. The result has `matched` at zero, and the caller sets it.
    ///
    /// `spread_secs` spreads the rows over a window, as on Postgres. The
    /// delivery of a `CALLBACK` row and the requeued task of an `activity`
    /// row wait for their slots. A `workflow` row schedules nothing here.
    ///
    /// # Errors
    ///
    /// Returns no error of its own. Each row error goes into the result.
    pub fn replay_dead_letter_batch(
        &mut self,
        ids: &[Uuid],
        spread_secs: Option<u64>,
    ) -> SqliteResult<BulkDlqResult> {
        let mut result = BulkDlqResult {
            matched: 0,
            acted_on: 0,
            skipped: 0,
            ids: Vec::with_capacity(ids.len()),
            dry_run: false,
            failures: Vec::new(),
        };
        let window = redrive_spread_window(spread_secs, ids.len());
        let schedule = redrive_schedule((self.now_fn)(), window, ids);
        for (&id, not_before) in ids.iter().zip(schedule) {
            match self.replay_dead_letter_at(id, not_before) {
                Ok(_) => {
                    result.acted_on += 1;
                    result.ids.push(id.to_string());
                }
                Err(SqliteError::DeadLetterNotFound(_)) => result.skipped += 1,
                Err(error) => result.failures.push(BulkDlqFailure {
                    id: id.to_string(),
                    reason: error.to_string(),
                }),
            }
        }
        Ok(result)
    }

    /// The number of rows that `selection` matches, before its limit.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn count_bulk_filter_matches(&self, selection: &DeadLetterSelection) -> SqliteResult<i64> {
        count_bulk_matches(&self.conn, selection)
    }

    /// The match count of `selection` and the ids of its rows. See
    /// [`bulk_matches`].
    fn bulk_matches(&self, selection: &DeadLetterSelection) -> SqliteResult<(usize, Vec<Uuid>)> {
        bulk_matches(&self.conn, selection)
    }

    /// Replay the dead letters that `selection` matches, as the Postgres
    /// `bulk_replay_dead_letters` does. A dry run writes nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error when the selection fails. Each row error
    /// goes into the result.
    pub fn bulk_replay_dead_letters(
        &mut self,
        selection: &DeadLetterSelection,
    ) -> SqliteResult<BulkDlqResult> {
        let (matched, ids) = self.bulk_matches(selection)?;
        if selection.filter.dry_run {
            return Ok(dry_run_result(matched, &ids));
        }
        let mut result = self.replay_dead_letter_batch(&ids, selection.filter.spread_secs)?;
        result.matched = matched;
        Ok(result)
    }

    /// Delete the dead letters `ids` in one statement. Returns the ids that
    /// went. An id that is gone already is not in the result.
    ///
    /// # Errors
    ///
    /// Returns a persistence error. Then no row goes.
    pub fn discard_dead_letters_batch(&mut self, ids: &[Uuid]) -> SqliteResult<Vec<Uuid>> {
        stored::delete_many(&self.conn, ids)
    }

    /// Delete the dead letters that `selection` matches, as the Postgres
    /// `bulk_discard_dead_letters` does. A dry run deletes nothing.
    ///
    /// A failed delete is not an error. It goes into the failures, one for
    /// each selected id, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns a persistence error when the selection fails.
    pub fn bulk_discard_dead_letters(
        &mut self,
        selection: &DeadLetterSelection,
    ) -> SqliteResult<BulkDlqResult> {
        let (matched, ids) = self.bulk_matches(selection)?;
        if selection.filter.dry_run {
            return Ok(dry_run_result(matched, &ids));
        }
        Ok(match self.discard_dead_letters_batch(&ids) {
            Ok(deleted) => {
                let deleted: HashSet<Uuid> = deleted.into_iter().collect();
                let acted: Vec<String> = ids
                    .iter()
                    .filter(|id| deleted.contains(id))
                    .map(ToString::to_string)
                    .collect();
                BulkDlqResult {
                    matched,
                    acted_on: acted.len(),
                    skipped: ids.len() - acted.len(),
                    ids: acted,
                    dry_run: false,
                    failures: Vec::new(),
                }
            }
            Err(error) => {
                let reason = error.to_string();
                BulkDlqResult {
                    matched,
                    acted_on: 0,
                    skipped: 0,
                    ids: Vec::new(),
                    dry_run: false,
                    failures: ids
                        .iter()
                        .map(|id| BulkDlqFailure {
                            id: id.to_string(),
                            reason: reason.clone(),
                        })
                        .collect(),
                }
            }
        })
    }

    /// The number of rows that match `filter`, before its cap.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn count_redrive_filter_matches(&self, filter: &RedriveFilter) -> SqliteResult<i64> {
        count_redrive_matches(&self.conn, filter)
    }

    /// Redrive the dead letter `id`, as the Postgres `redrive_dead_letter`
    /// does. `reason` goes into the `WorkflowRedriven` event.
    ///
    /// A missing row is [`RedriveOutcome::Skipped`], so a second redrive is
    /// a no-op. A live run also skips, and its stale row goes. A `FAILED`
    /// run reopens. The outcome then carries the id of the run, because a
    /// run here has no task row.
    ///
    /// A `CALLBACK` row redrives its completion delivery and carries the
    /// delivery id. A run with no such delivery skips, and the row stays.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::DeadLetterRefused`] for a run in another
    /// terminal state or with erased payloads. The row then stays. Returns
    /// [`SqliteError::ExecutionNotFound`] when the run is gone.
    pub fn redrive_dead_letter(
        &mut self,
        id: Uuid,
        reason: Option<&str>,
    ) -> SqliteResult<RedriveOutcome> {
        self.redrive_dead_letter_at(id, reason, None)
    }

    /// [`redrive_dead_letter`](Self::redrive_dead_letter) for a run that
    /// becomes due at `not_before`. The execution and SLA windows start at
    /// that slot, as on Postgres. `None` starts them now.
    fn redrive_dead_letter_at(
        &mut self,
        id: Uuid,
        reason: Option<&str>,
        not_before: Option<Timestamp>,
    ) -> SqliteResult<RedriveOutcome> {
        let now = (self.now_fn)();
        let tx = self.conn.transaction()?;
        let Some(row) = stored::get(&tx, id)? else {
            return Ok(RedriveOutcome::Skipped);
        };
        if is_callback(&row) {
            // An unknown delivery is a no-op, as a second redrive is. The
            // dead letter then stays, as on Postgres.
            return match redrive_callback(&tx, &row, not_before, now) {
                Ok(delivery) => {
                    tx.commit()?;
                    Ok(RedriveOutcome::Redriven(delivery))
                }
                Err(SqliteError::DeadLetterNotFound(_)) => Ok(RedriveOutcome::Skipped),
                Err(error) => Err(error),
            };
        }
        let exec = run_of(&row)?;
        let run = stored::redrive_run(&tx, exec)?.ok_or(SqliteError::ExecutionNotFound(exec))?;
        if LIVE_STATES.contains(&run.state.as_str()) {
            stored::delete(&tx, id)?;
            tx.commit()?;
            return Ok(RedriveOutcome::Skipped);
        }
        if run.state != "FAILED" {
            return Err(SqliteError::DeadLetterRefused(format!(
                "cannot redrive dead-letter {id}: owning execution {exec} is {} \
                 (terminal, not resurrectable)",
                run.state
            )));
        }
        // A redrive runs user code on the input again. An erasure leaves a
        // tombstone there, so refuse the redrive, as Postgres does.
        if autumn_harvest::erase::execution_input_is_erased(&run.input) {
            return Err(SqliteError::DeadLetterRefused(format!(
                "cannot redrive: workflow execution {exec} has erased payloads"
            )));
        }
        let window_start = not_before.map_or(now, |at| at.max(now)).as_millisecond();
        let windows = ReopenWindows {
            earliest_drive: not_before.map(Timestamp::as_millisecond),
            deadline: run
                .execution_timeout_ms
                .map(|ms| window_start.saturating_add(ms)),
            sla_deadline: run.sla_ms.map(|ms| window_start.saturating_add(ms)),
        };
        let history = store::load_history(&tx, exec)?;
        let plan = redrive_plan(
            &history,
            is_activity(&row).then_some((row.original_task_id, activity_name(&row))),
            &queue::closed_tasks(&tx, exec)?,
        );
        store::append_event(
            &tx,
            exec,
            &WorkflowEvent::WorkflowRedriven {
                redriven_at: now,
                dead_letter_id: id,
                reason: reason.map(str::to_string),
                activity_quarantine: is_activity_quarantine(&history, &plan, &row.error),
            },
        )?;
        if !stored::reopen_failed(&tx, exec, &windows)? {
            return Err(SqliteError::DeadLetterRefused(format!(
                "workflow execution {exec} is no longer FAILED"
            )));
        }
        let slot = Reopen {
            due: window_start,
            closed_at: run.closed_at.map(|micros| micros / 1000),
            not_before,
            now,
        };
        reopen_run_tasks(&tx, &row, exec, &plan, &self.payload_codecs, &slot)?;
        stored::delete(&tx, id)?;
        tx.commit()?;
        // The cache holds the sealed history, without the new event.
        self.history_cache.forget(exec);
        Ok(RedriveOutcome::Redriven(exec.as_uuid()))
    }

    /// Redrive the dead letters that match `filter`, as the Postgres
    /// `redrive_dead_letters` does. A dry run writes nothing.
    ///
    /// Each row goes in its own transaction. A bulk redrive spreads the
    /// reopened runs over the window of `filter.spread_secs`. Each row
    /// records one `harvest.dlq.redriven` metric with its outcome.
    ///
    /// # Errors
    ///
    /// Returns a persistence error when the selection fails. Each row error
    /// goes into the result.
    pub fn redrive_dead_letters(
        &mut self,
        filter: &RedriveFilter,
        reason: Option<&str>,
    ) -> SqliteResult<RedriveResult> {
        let rows = stored::redrive_candidates(&self.conn, filter)?;
        let matched = rows.len();
        let cap = usize::try_from(filter.effective_max()).unwrap_or(usize::MAX);
        let rows: Vec<(Uuid, String)> = rows.into_iter().take(cap).collect();
        if filter.dry_run {
            return Ok(RedriveResult {
                matched,
                redriven: 0,
                skipped: 0,
                failed: 0,
                ids: rows.iter().map(|(id, _)| id.to_string()).collect(),
                dry_run: true,
                failures: Vec::new(),
            });
        }
        let ids: Vec<Uuid> = rows.iter().map(|(id, _)| *id).collect();
        let window = redrive_spread_window(filter.spread_secs, ids.len());
        let schedule = redrive_schedule((self.now_fn)(), window, &ids);
        let mut result = RedriveResult {
            matched,
            redriven: 0,
            skipped: 0,
            failed: 0,
            ids: Vec::with_capacity(ids.len()),
            dry_run: false,
            failures: Vec::new(),
        };
        for ((id, queue), not_before) in rows.iter().zip(schedule) {
            let outcome = match self.redrive_dead_letter_at(*id, reason, not_before) {
                Ok(RedriveOutcome::Redriven(_)) => {
                    result.redriven += 1;
                    result.ids.push(id.to_string());
                    "redriven"
                }
                Ok(RedriveOutcome::Skipped) => {
                    result.skipped += 1;
                    "skipped"
                }
                Err(error) => {
                    result.failures.push(BulkDlqFailure {
                        id: id.to_string(),
                        reason: error.to_string(),
                    });
                    "failed"
                }
            };
            self.metrics.record_dlq_redriven(queue, outcome);
        }
        result.failed = result.failures.len();
        Ok(result)
    }
}

impl SqliteReader {
    /// The dead letters, newest first, as
    /// [`SqliteRuntime::list_dead_letters`] reads them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt stored value.
    pub fn list_dead_letters(
        &self,
        limit: i64,
        owner: Option<&str>,
    ) -> SqliteResult<Vec<DeadLetter>> {
        stored::list(&self.conn, limit, owner)
    }

    /// The dead letters that `selection` matches, newest first, at most
    /// `limit`. The Vantage dead-letter page reads them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt stored value.
    pub fn list_selected_dead_letters(
        &self,
        selection: &DeadLetterSelection,
        limit: i64,
    ) -> SqliteResult<Vec<DeadLetter>> {
        stored::list_selected(&self.conn, selection, limit)
    }

    /// The number of dead letters in this file.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn dead_letter_count(&self) -> SqliteResult<i64> {
        stored::count(&self.conn)
    }

    /// The age in whole seconds at `now` of the newest dead letter of this
    /// file, rounded up. `None` when the file holds no dead letter.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn dead_letter_newest_age_secs(&self, now: Timestamp) -> SqliteResult<Option<i64>> {
        stored::newest_age_secs(&self.conn, now)
    }

    /// The aggregate of the dead letters of this file, as
    /// [`SqliteRuntime::aggregate_dead_letters`] computes it.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt stored value.
    pub fn aggregate_dead_letters(
        &self,
        params: &DlqAggregateParams,
    ) -> SqliteResult<DlqAggregatePartial> {
        aggregate(&self.conn, params)
    }

    /// The dead letter `id`, or `None` when this file does not hold it.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt stored value.
    pub fn dead_letter(&self, id: Uuid) -> SqliteResult<Option<DeadLetter>> {
        stored::get(&self.conn, id)
    }

    /// The number of rows that `selection` matches, as
    /// [`SqliteRuntime::count_bulk_filter_matches`] counts them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn count_bulk_filter_matches(&self, selection: &DeadLetterSelection) -> SqliteResult<i64> {
        count_bulk_matches(&self.conn, selection)
    }

    /// The number of rows that `filter` matches, as
    /// [`SqliteRuntime::count_redrive_filter_matches`] counts them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn count_redrive_filter_matches(&self, filter: &RedriveFilter) -> SqliteResult<i64> {
        count_redrive_matches(&self.conn, filter)
    }
}

/// The match count of `selection` on `conn` and the ids of its rows, oldest
/// first, up to its limit. A cause dimension filters before the limit, as
/// on Postgres.
fn bulk_matches(
    conn: &rusqlite::Connection,
    selection: &DeadLetterSelection,
) -> SqliteResult<(usize, Vec<Uuid>)> {
    let filter = &selection.filter;
    let rows: Vec<Uuid> = stored::bulk_candidates(conn, selection)?
        .into_iter()
        .filter(|(_, error)| filter.cause_matches(error))
        .map(|(id, _)| id)
        .collect();
    let limit = usize::try_from(filter.effective_limit()).unwrap_or(usize::MAX);
    let matched = rows.len();
    Ok((matched, rows.into_iter().take(limit).collect()))
}

/// The number of rows on `conn` that `selection` matches, before its limit.
fn count_bulk_matches(
    conn: &rusqlite::Connection,
    selection: &DeadLetterSelection,
) -> SqliteResult<i64> {
    Ok(i64::try_from(bulk_matches(conn, selection)?.0).unwrap_or(i64::MAX))
}

/// The number of rows on `conn` that `filter` matches, before its cap.
fn count_redrive_matches(conn: &rusqlite::Connection, filter: &RedriveFilter) -> SqliteResult<i64> {
    let rows = stored::redrive_candidates(conn, filter)?;
    Ok(i64::try_from(rows.len()).unwrap_or(i64::MAX))
}

/// The aggregate of the dead letters on `conn`, as the Postgres
/// `aggregate_dead_letters` computes it for one shard.
fn aggregate(
    conn: &rusqlite::Connection,
    params: &DlqAggregateParams,
) -> SqliteResult<DlqAggregatePartial> {
    let (total, rows) = stored::aggregate_rows(conn, params)?;
    let filtered_total = i64::try_from(rows.len()).unwrap_or(i64::MAX);
    let names = if params.group_by.contains(&DlqGroupDimension::WorkflowName) {
        let execs: Vec<Uuid> = rows.iter().filter_map(|row| row.1).collect();
        stored::workflow_names(conn, &execs)?
    } else {
        std::collections::HashMap::new()
    };
    let groups = group_dead_letter_rows(rows, params, &names);
    Ok(DlqAggregatePartial {
        total,
        filtered_total,
        groups: groups.into_values().collect(),
    })
}

/// Whether `row` is the dead letter of a completion delivery. The match
/// ignores case, as on Postgres.
fn is_callback(row: &DeadLetter) -> bool {
    row.task_type
        .eq_ignore_ascii_case(autumn_harvest::completion_callback::CALLBACK_DEAD_LETTER_TASK_TYPE)
}

/// Redrive the delivery of the `CALLBACK` dead letter `row` in `tx`, as the
/// Postgres `redrive_callback_dead_letter` does. Returns the delivery id.
///
/// The delivery becomes due at `not_before`, or at `now` without a slot.
/// A delivery id is stable across redrives, so it stands in for the id of
/// a new task.
///
/// # Errors
///
/// Returns [`SqliteError::DeadLetterNotFound`] when the run has no such
/// delivery. Returns [`SqliteError::DeadLetterRefused`] with the Postgres
/// text for a row with no run, or for a delivery that is not `FAILED`.
fn redrive_callback(
    tx: &rusqlite::Connection,
    row: &DeadLetter,
    not_before: Option<Timestamp>,
    now: Timestamp,
) -> SqliteResult<Uuid> {
    let exec = row
        .workflow_exec_id
        .map(ExecutionId::from_uuid)
        .ok_or_else(|| {
            SqliteError::DeadLetterRefused(format!(
                "dead-letter {} is a CALLBACK entry with no workflow_exec_id",
                row.id
            ))
        })?;
    let due = not_before.unwrap_or(now).as_millisecond();
    let delivery = row.original_task_id;
    match callbacks::redrive(tx, exec, delivery, due, now.as_microsecond())? {
        DeliveryRedriveOutcome::Redriven => Ok(delivery),
        DeliveryRedriveOutcome::NotFound => Err(SqliteError::DeadLetterNotFound(row.id)),
        DeliveryRedriveOutcome::NotFailed { current_state } => {
            Err(SqliteError::DeadLetterRefused(format!(
                "cannot replay dead-letter {}: completion delivery {delivery} is \
                 {current_state}, not FAILED",
                row.id
            )))
        }
    }
}

/// The run of the dead letter `row`.
fn run_of(row: &DeadLetter) -> SqliteResult<ExecutionId> {
    row.workflow_exec_id
        .map(ExecutionId::from_uuid)
        .ok_or_else(|| SqliteError::corrupt("dead letter exec_id"))
}

/// The result of a bulk dry run: the match count and the ids it would act
/// on.
fn dry_run_result(matched: usize, ids: &[Uuid]) -> BulkDlqResult {
    BulkDlqResult {
        matched,
        acted_on: 0,
        skipped: 0,
        ids: ids.iter().map(ToString::to_string).collect(),
        dry_run: true,
        failures: Vec::new(),
    }
}

/// Whether `row` is the dead letter of an activity task.
fn is_activity(row: &DeadLetter) -> bool {
    row.task_type.eq_ignore_ascii_case("activity")
}

/// The activity name of the dead letter `row`.
fn activity_name(row: &DeadLetter) -> &str {
    row.activity_name.as_deref().unwrap_or_default()
}

/// When the tasks of a reopened run become due.
struct Reopen {
    /// The due time in epoch milliseconds.
    due: i64,
    /// When the run closed, in epoch milliseconds.
    closed_at: Option<i64>,
    /// The slot of the redrive, if any.
    not_before: Option<Timestamp>,
    /// The time of the redrive.
    now: Timestamp,
}

/// Open the closed rows of the reopened run `exec` again (issue #3095).
///
/// The seal closed the tasks and held the timers. The history still waits
/// for them, so the run stalls without these rows. The activity of the dead
/// letter `row` gets a new task with a fresh retry budget, and each pending
/// sibling gets its own row back. The run row itself drives the workflow, so
/// this backend has no workflow task to open.
fn reopen_run_tasks(
    tx: &rusqlite::Connection,
    row: &DeadLetter,
    exec: ExecutionId,
    plan: &RedrivePlan,
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
    slot: &Reopen,
) -> SqliteResult<()> {
    let shift = slot
        .closed_at
        .map_or(0, |at| slot.due.saturating_sub(at).max(0));
    for &task_id in &plan.siblings {
        queue::reopen_closed_task(tx, task_id, slot.due, shift)?;
    }
    queue::release_held_timers(tx, exec)?;
    if is_activity(row)
        && let Some(task_id) = requeue_activity(
            tx,
            row,
            exec,
            plan.activity,
            codecs,
            slot.not_before,
            slot.now,
        )?
    {
        queue::carry_starts(tx, task_id, row.original_task_id)?;
    }
    Ok(())
}

/// Put the activity of the dead letter `row` back on the queue, as the
/// Postgres replay does. Returns the id of the new task row.
///
/// The new task runs `activity`. A replay takes it from the shared
/// `replayed_activity` rule, and a redrive from the shared `redrive_plan`.
/// With no pending activity, the task would have no work. The Postgres worker
/// drops such a task at its claim, so this replay adds none and returns
/// `None`.
///
/// The task becomes due at `not_before`, or at `now` without a slot. Its
/// `scheduled_at` anchor is the same time, as the Postgres `requeue_params`
/// sets it. So a spread replay holds each task until its slot.
///
/// The input is decoded once under the shared `open_dead_letter_input`
/// rule. A decoded input takes the column form of the enqueue. An input
/// that does not decode keeps its stored bytes, and no codec sees it. The
/// task keeps the attempt cap of the dead letter, and the worker resolves
/// the other defaults of the activity at its first claim.
///
/// # Errors
///
/// Returns [`SqliteError::DeadLetterRefused`] when more than one activity
/// of the name waits, the codec error of the enqueue, or a persistence
/// error.
fn requeue_activity(
    tx: &rusqlite::Connection,
    row: &DeadLetter,
    exec: ExecutionId,
    activity: ReplayedActivity,
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
    not_before: Option<Timestamp>,
    now: Timestamp,
) -> SqliteResult<Option<Uuid>> {
    let name = activity_name(row);
    let activity_id = match activity {
        ReplayedActivity::Pending(activity_id) => activity_id,
        ReplayedActivity::Settled => return Ok(None),
        ReplayedActivity::Ambiguous => {
            return Err(SqliteError::DeadLetterRefused(format!(
                "dead letter {} names activity '{name}', and more than one scheduled \
                 activity of that name waits in its run",
                row.id
            )));
        }
    };
    let (input, decoded) = open_dead_letter_input(codecs, row.input.clone());
    let max_attempts = u32::try_from(row.attempts.max(1)).unwrap_or(1);
    let due = not_before.unwrap_or(now).as_millisecond();
    let task_id = if decoded {
        queue::enqueue_activity(
            tx,
            exec,
            activity_id,
            name,
            &input,
            &row.queue_name,
            due,
            Some(max_attempts),
            None,
            None,
            None,
            false,
        )?
    } else {
        queue::enqueue_activity_stored(
            tx,
            exec,
            activity_id,
            name,
            &input,
            &row.queue_name,
            due,
            Some(max_attempts),
        )?
    };
    task_id
        .parse()
        .map_err(|error| SqliteError::Corrupt(format!("task id {task_id:?}: {error}")))
        .map(Some)
}
