//! Pause and resume of an activity type and of a queue.
//!
//! The rules and the result types are those of the Postgres
//! `activity_pause` and `queue_pause` modules. See
//! [`dispatch_pause`](crate::dispatch_pause) for the stored rows and the
//! claim gate.
//!
//! A queue hold holds the decision cycles of each run on the queue too, as a
//! Postgres hold holds the workflow tasks of the queue. A drive of a held
//! run runs no cycle and returns [`RunState::QueueHeld`](crate::RunState::QueueHeld).
//! It still runs the activity tasks of the run on a queue with no hold.
//!
//! One rule differs, because this backend has one shard: every hold is
//! fleet-wide, so `scope_shard_id` is always `None`.

use autumn_harvest::activity_pause::{
    ActivityPauseOutcome, ActivityResumeOutcome, PausedActivity, validate_activity_name,
};
use autumn_harvest::queue_pause::{PauseOutcome, PausedQueue, ResumeOutcome, validate_queue_name};
use autumn_harvest::{ExecutionId, HarvestError, HarvestResult};
use jiff::Timestamp;

use crate::dispatch_pause::{self as stored, Hold, HoldRow};
use crate::error::{SqliteError, SqliteResult};
use crate::remote_task::{self, PauseScope};
use crate::worker;

use super::SqliteRuntime;
use super::outcome::RunState;

/// The name that `validate` accepts, or the Postgres refusal as
/// [`SqliteError::InvalidPause`].
fn checked(validated: HarvestResult<String>) -> SqliteResult<String> {
    validated.map_err(|error| match error {
        HarvestError::Config(message) => SqliteError::InvalidPause(message),
        other => SqliteError::InvalidPause(other.to_string()),
    })
}

/// The timestamp of stored epoch microseconds.
fn timestamp_of(micros: i64) -> SqliteResult<Timestamp> {
    Timestamp::from_microsecond(micros).map_err(|_| SqliteError::corrupt("paused_at"))
}

/// The whole seconds from a hold at `paused_at` epoch microseconds to `now`.
/// It is never negative, as on Postgres.
fn held_secs(paused_at: i64, now: Timestamp) -> i64 {
    now.as_microsecond()
        .saturating_sub(paused_at)
        .max(0)
        .div_euclid(1_000_000)
}

impl SqliteRuntime {
    /// Hold dispatch of the activity type `activity_name`, as the Postgres
    /// `activity_pause::pause_activity` does.
    ///
    /// The hold is a durable row that the claim reads, on every run. Each
    /// `PENDING` task of the type stays `PENDING` and spends no attempt. Its
    /// start budget does not apply while it is held, and its total deadline
    /// still does. A published task that no file admitted goes back to
    /// `PENDING` first, so the hold covers it too. A task that already runs
    /// is not touched. The call writes nothing to the history.
    ///
    /// A repeat pause succeeds with `newly_paused` set to `false` and keeps
    /// the first reason, actor and time. `held_task_count` is the count of
    /// the `PENDING` tasks of the type at the call.
    ///
    /// The name is matched exactly. A local activity runs inside the cycle
    /// and takes no task, so a hold on its name holds nothing. The Postgres
    /// management API refuses such a name, and this call does not.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::InvalidPause`] for a blank name, a name with
    ///   surrounding whitespace or a name over 255 bytes.
    /// - A persistence error if the hold cannot be written.
    pub fn pause_activity(
        &mut self,
        activity_name: &str,
        reason: &str,
        paused_by: &str,
    ) -> SqliteResult<ActivityPauseOutcome> {
        let name = checked(validate_activity_name(activity_name))?;
        let (row, held_task_count, newly_paused) =
            self.place_hold(Hold::Activity, &name, reason, paused_by)?;
        Ok(ActivityPauseOutcome {
            activity_name: row.name,
            newly_paused,
            reason: row.reason,
            paused_by: row.paused_by,
            paused_at: timestamp_of(row.paused_at)?,
            scope_shard_id: None,
            held_task_count,
        })
    }

    /// Release the hold on the activity type `activity_name`, as the
    /// Postgres `activity_pause::resume_activity` does.
    ///
    /// One transaction deletes the hold and credits the held time to the
    /// start budget of each due `PENDING` task of the type. A task scheduled
    /// before the hold keeps its earlier wait. A task scheduled in the hold
    /// starts its budget at the resume. The call writes nothing to the
    /// history.
    ///
    /// A resume of a type with no hold succeeds with `newly_resumed` set to
    /// `false` and changes nothing.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::InvalidPause`] for a name that
    ///   [`pause_activity`](Self::pause_activity) refuses.
    /// - A persistence error if the resume cannot be written.
    pub fn resume_activity(&mut self, activity_name: &str) -> SqliteResult<ActivityResumeOutcome> {
        let name = checked(validate_activity_name(activity_name))?;
        let released = self.release_hold(Hold::Activity, &name)?;
        Ok(match released {
            None => ActivityResumeOutcome {
                activity_name: name,
                newly_resumed: false,
                released_task_count: 0,
                paused_duration_secs: 0,
                released_reason: None,
                released_paused_by: None,
            },
            Some((row, released_task_count, paused_duration_secs)) => ActivityResumeOutcome {
                activity_name: row.name,
                newly_resumed: true,
                released_task_count,
                paused_duration_secs,
                released_reason: Some(row.reason),
                released_paused_by: Some(row.paused_by),
            },
        })
    }

    /// Every held activity type with its held backlog, oldest hold first,
    /// as the Postgres `activity_pause::list_paused_activities` reads.
    ///
    /// A hold with no held task is listed with a count of `0`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn list_paused_activities(&self) -> SqliteResult<Vec<PausedActivity>> {
        paused_activities(&self.conn, (self.now_fn)().as_millisecond())
    }

    /// Hold dispatch on the queue `queue_name`, as the Postgres
    /// `queue_pause::pause_queue` does.
    ///
    /// The hold applies to each `PENDING` activity task of the queue, with
    /// the rules of [`pause_activity`](Self::pause_activity). It also holds
    /// the decision cycles of each run on the queue. A held run runs no
    /// cycle until the resume, so its timers and its local activities wait
    /// too. Its activity tasks of another queue still run. A run deadline
    /// still ends a held run.
    ///
    /// The held count also counts the held decision cycles, as the
    /// Postgres count includes the `PENDING` workflow tasks of the queue.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::InvalidPause`] for a blank name, a name with
    ///   surrounding whitespace, a name over 255 bytes or a blank reason.
    /// - A persistence error if the hold cannot be written.
    pub fn pause_queue(
        &mut self,
        queue_name: &str,
        reason: &str,
        actor: &str,
    ) -> SqliteResult<PauseOutcome> {
        let name = checked(validate_queue_name(queue_name))?;
        if reason.trim().is_empty() {
            return Err(SqliteError::InvalidPause(
                "a queue pause requires a non-empty reason".to_string(),
            ));
        }
        let (row, held_task_count, newly_paused) =
            self.place_hold(Hold::Queue, &name, reason, actor)?;
        self.release_queue_slots(&name)?;
        self.withdraw_unpublished_decisions(&name);
        Ok(PauseOutcome {
            queue_name: row.name,
            newly_paused,
            reason: row.reason,
            paused_by: row.paused_by,
            paused_at: timestamp_of(row.paused_at)?,
            scope_shard_id: None,
            held_task_count,
        })
    }

    /// Release the hold on the queue `queue_name`, as the Postgres
    /// `queue_pause::resume_queue` does.
    ///
    /// The credit follows the rules of
    /// [`resume_activity`](Self::resume_activity). Postgres keeps no record
    /// of the resume actor, so `actor` only names the caller.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::InvalidPause`] for a name that
    ///   [`pause_queue`](Self::pause_queue) refuses.
    /// - A persistence error if the resume cannot be written.
    pub fn resume_queue(&mut self, queue_name: &str, actor: &str) -> SqliteResult<ResumeOutcome> {
        let name = checked(validate_queue_name(queue_name))?;
        let _ = actor;
        let released = self.release_hold(Hold::Queue, &name)?;
        Ok(match released {
            None => ResumeOutcome {
                queue_name: name,
                newly_resumed: false,
                released_task_count: 0,
                paused_duration_secs: 0,
                released_reason: None,
                released_paused_by: None,
            },
            Some((row, released_task_count, paused_duration_secs)) => ResumeOutcome {
                queue_name: row.name,
                newly_resumed: true,
                released_task_count,
                paused_duration_secs,
                released_reason: Some(row.reason),
                released_paused_by: Some(row.paused_by),
            },
        })
    }

    /// Every held queue with its held backlog, oldest hold first, as the
    /// Postgres `queue_pause::list_paused_queues` reads.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn list_paused_queues(&self) -> SqliteResult<Vec<PausedQueue>> {
        paused_queues(&self.conn, (self.now_fn)().as_millisecond())
    }

    /// Count the held backlog and place the hold in one transaction.
    /// Returns the stored row, the count and whether this call placed it.
    ///
    /// A published task that no file admitted goes back to `PENDING` first,
    /// see [`withdraw_unadmitted`](crate::remote_task::withdraw_unadmitted).
    /// So the count includes it, as the Postgres count includes a `PENDING`
    /// row that no worker claimed.
    fn place_hold(
        &mut self,
        hold: Hold,
        name: &str,
        reason: &str,
        paused_by: &str,
    ) -> SqliteResult<(HoldRow, i64, bool)> {
        let now = (self.now_fn)();
        let paused_at = now.as_microsecond();
        let tx = self.conn.transaction()?;
        let scope = match hold {
            Hold::Activity => PauseScope::Activity(name),
            Hold::Queue => PauseScope::Queue(name),
        };
        remote_task::withdraw_unadmitted(&tx, scope)?;
        let backlog = stored::held_count(&tx, hold, name, now.as_millisecond())?;
        let (row, added) = stored::place(&tx, hold, name, reason, paused_by, paused_at)?;
        tx.commit()?;
        Ok((row, backlog, added))
    }

    /// Run the ready activity tasks of `exec`, a run on a held queue, then
    /// return `held`.
    ///
    /// A Postgres hold holds the rows of its own queue only. A worker of
    /// another queue claims an activity task of a held run, so that task
    /// keeps its start budget. Here a held run runs no cycle, so its drive
    /// runs those tasks. The claim skips each task of a held queue, as in a
    /// cycle. The drain fires no timer, because a timer wakes the cycle.
    ///
    /// A run whose decision is out runs nothing, so its verdict reads the
    /// tail that it decided. Each branch of an activity race can run in the
    /// hold. Each branch is a Postgres row that a worker claims while no
    /// workflow task runs. The first deadline of the run bounds the drain,
    /// as in a cycle.
    pub(super) async fn drain_held_run(
        &mut self,
        exec: ExecutionId,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        row: crate::store::CycleRow,
        held: RunState,
    ) -> SqliteResult<RunState> {
        if self.remote_decisions.waits_for_verdict(exec) {
            return Ok(held);
        }
        let crate::store::CycleRow {
            config,
            workflow_name,
            workflow_id,
            context_headers,
            ..
        } = row;
        let context_headers = context_headers.unwrap_or_default();
        let shard_label = self.shard_label();
        let activity_defaults = std::sync::Arc::clone(self.run_defaults());
        let progress = self.activity_progress_sink();
        let deadline = config.earliest_deadline();
        let finished = {
            let owner = worker::RunOwner {
                workflow_id: &workflow_id,
                workflow_type: &workflow_name,
                tenant: config.tenant.as_deref(),
                context_headers: &context_headers,
                state: &self.shared_state,
                codecs: &self.payload_codecs,
                sessions: crate::session::SessionHost {
                    worker_id: &self.worker_id,
                    max_sessions: self.max_sessions,
                },
                quota: self
                    .workflow_policies
                    .get(&workflow_name)
                    .and_then(|policy| policy.admission().quota),
                labels: &self.worker_labels,
                breakers: &self.breakers,
                cost_hold: self.cost_hold.as_ref(),
                result_store: self.payload_offloader.as_deref().map(|offloader| {
                    worker::ResultStore {
                        offloader,
                        codecs: &self.payload_codecs,
                    }
                }),
                metrics: &self.metrics,
                activity_defaults: &activity_defaults,
                served_queues: self.served_queues.as_deref(),
                fair_claims: self.fair_claims,
                worker_build: &self.worker_build,
                task_outcomes: self.task_outcomes.as_deref(),
                shard_label,
                fairness_key: config.fairness_key.as_deref(),
                write_ledger: self.write_ledger.as_ref(),
                progress,
            };
            let drain = worker::drain_ready_tasks(
                &mut self.conn,
                exec,
                &owner,
                now,
                failure_now,
                &self.activities,
                false,
                self.claim_sync,
                None,
            );
            match deadline {
                Some((at, _)) => {
                    let left = at.saturating_sub(failure_now()).max(0).unsigned_abs();
                    worker::within_budget(drain, std::time::Duration::from_millis(left)).await
                }
                None => Some(drain.await),
            }
        };
        match (finished, deadline) {
            (Some(drained), _) => drained.map(|_| held),
            // A body past the bound is dropped, as in a cycle. The seal then
            // removes its `RUNNING` task.
            (None, Some((at, kind))) => {
                let now = failure_now().max(at);
                let fired = config.fired_timeout(now).unwrap_or((at, kind));
                self.seal_timed_out(exec, fired, now)
            }
            (None, None) => Ok(held),
        }
    }

    /// Take the slot from each admitted local activity of a run on `queue`,
    /// as a pause of the run takes it.
    ///
    /// A held Postgres workflow task stays `PENDING`, so it holds no slot
    /// of its key. Here the body passes the slot gate again after the
    /// resume. So a run of the key that took the slot in the hold keeps it.
    fn release_queue_slots(&mut self, queue: &str) -> SqliteResult<()> {
        for exec in self.remote_decisions.slot_admissions() {
            match crate::store::name_and_queue_of(&self.conn, exec) {
                Ok((_, run_queue)) if run_queue == queue => {
                    self.remote_decisions.release_admitted_slot(exec);
                }
                Ok(_) | Err(SqliteError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Delete the hold and credit its held time in one transaction. Returns
    /// the deleted row, the count of the credited tasks and the held
    /// seconds, or `None` when `name` has no hold.
    fn release_hold(
        &mut self,
        hold: Hold,
        name: &str,
    ) -> SqliteResult<Option<(HoldRow, i64, i64)>> {
        let now = (self.now_fn)();
        let tx = self.conn.transaction()?;
        let released = stored::release(&tx, hold, name, now.as_millisecond())?;
        tx.commit()?;
        Ok(released.map(|(row, count)| {
            let secs = held_secs(row.paused_at, now);
            (row, count, secs)
        }))
    }
}

/// Every held activity type of the file at `conn`, oldest hold first.
fn paused_activities(conn: &rusqlite::Connection, now: i64) -> SqliteResult<Vec<PausedActivity>> {
    stored::list(conn, Hold::Activity, now)?
        .into_iter()
        .map(|(row, held_task_count)| {
            Ok(PausedActivity {
                activity_name: row.name,
                reason: row.reason,
                paused_by: row.paused_by,
                paused_at: timestamp_of(row.paused_at)?,
                scope_shard_id: None,
                held_task_count,
            })
        })
        .collect()
}

/// Every held queue of the file at `conn` at `now` epoch milliseconds,
/// oldest hold first.
fn paused_queues(conn: &rusqlite::Connection, now: i64) -> SqliteResult<Vec<PausedQueue>> {
    stored::list(conn, Hold::Queue, now)?
        .into_iter()
        .map(|(row, held_task_count)| {
            Ok(PausedQueue {
                queue_name: row.name,
                reason: row.reason,
                paused_by: row.paused_by,
                paused_at: timestamp_of(row.paused_at)?,
                scope_shard_id: None,
                held_task_count,
            })
        })
        .collect()
}

impl crate::SqliteReader {
    /// Every held activity type with its held backlog, as
    /// [`SqliteRuntime::list_paused_activities`] reads them. A process that
    /// does not drive the file reads them here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn list_paused_activities(&self) -> SqliteResult<Vec<PausedActivity>> {
        paused_activities(&self.conn, Timestamp::now().as_millisecond())
    }

    /// Every held queue with its held backlog, as
    /// [`SqliteRuntime::list_paused_queues`] reads them. A process that
    /// does not drive the file reads them here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn list_paused_queues(&self) -> SqliteResult<Vec<PausedQueue>> {
        paused_queues(&self.conn, Timestamp::now().as_millisecond())
    }
}
