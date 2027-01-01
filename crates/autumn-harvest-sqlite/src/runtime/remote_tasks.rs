//! The served queues of a runtime and its remote tasks.
//!
//! See [`remote_task`](crate::remote_task) for the flow.

use std::collections::HashMap;
use std::sync::Arc;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::failure::{self, IntoActivityErrorString as _};

use crate::dispatch;
use crate::error::SqliteResult;
use crate::queue;
use crate::remote_task::{
    self, RemoteAdmission, RemoteAdmit, RemoteKey, RemoteResult, RemoteRunning, RemoteTask,
};
use crate::remote_wire;
use crate::{store, worker};

use super::SqliteRuntime;
use super::cycle::{DeadLetter, FailSeal};

/// The error type of the failed attempt of a quarantined remote task. It is
/// the name of the Postgres poison-pill dead-letter reason.
const POISON_PILL_ERROR_TYPE: &str = "PoisonPill";

impl SqliteRuntime {
    /// Set the queues whose tasks this runtime claims inline.
    ///
    /// `None`, the default, serves each queue. A list keeps the inline claim
    /// to its queues and to the session tasks, as a Postgres worker polls
    /// only its own queues. The plugin sets a list when the fleet has a
    /// task market. [`publish_remote_tasks`](Self::publish_remote_tasks)
    /// then hands each other task to the market.
    pub fn set_served_queues(&mut self, queues: Option<Vec<String>>) {
        self.served_queues =
            queues.map(|queues| serde_json::to_string(&queues).unwrap_or_else(|_| "[]".to_owned()));
    }

    /// Mark up to `limit` ready tasks of the unserved queues as remote, and
    /// return them, oldest first.
    ///
    /// Each task passes the readiness steps of an inline claim first. A
    /// task past its start or total deadline times out here. The freeze
    /// resolves its defaults. A full concurrency key leaves it `PENDING`.
    /// Here the key counts its started tasks, and each publication of the
    /// key that waits for an admission
    /// ([`publish_load_of_key`](dispatch::publish_load_of_key)). A
    /// publication of another queue, activity, `requires` or run build
    /// stops counting after
    /// [`REMOTE_PUBLISH_HOLD_MS`](crate::REMOTE_PUBLISH_HOLD_MS). So the
    /// market holds at most the cap of a key for each such shape. A
    /// published task still holds no slot against an inline start until
    /// its admission. The publish then marks it `RUNNING` with its publish
    /// time. Session tasks never leave this runtime. With no served list,
    /// nothing is published.
    ///
    /// The publish takes no rate token. Each gate whose state lives in this
    /// file runs again when a serving process claims the task, in
    /// [`admit_remote_start`](Self::admit_remote_start). So a task that
    /// waits in the market spends no token, and a pause or a compat change
    /// after the publish still applies.
    ///
    /// The publish reads its candidates page after page, `limit` rows a
    /// page, until it marked `limit` tasks or read each ready task. A task
    /// that a gate skips stays `PENDING`. So a full page of tasks of a
    /// saturated key never hides a later task of another key.
    ///
    /// The task carries its frozen `requires` expression. Each serving
    /// process checks it against its own labels before its claim.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn publish_remote_tasks(&mut self, limit: usize) -> SqliteResult<Vec<RemoteTask>> {
        let Some(served) = self.served_queues.clone() else {
            return Ok(Vec::new());
        };
        let now = (self.now_fn)().as_millisecond();
        let build = self.worker_build.clone();
        let mut page = remote_task::Page {
            served: &served,
            build: &build,
            now,
            after: i64::MIN,
            limit: 1,
        };
        // A read with no write lock first. Most passes publish nothing.
        if remote_task::candidates(&self.conn, &page)?.is_empty() {
            return Ok(Vec::new());
        }
        page.limit = limit.max(1);
        let defaults = Arc::clone(self.run_defaults());
        let tx = queue::begin_claim(&mut self.conn)?;
        let marker = Publisher {
            activities: &self.activities,
            codecs: &self.payload_codecs,
            worker_id: &self.worker_id,
            defaults: &defaults,
            stores_results: self.payload_offloader.is_some(),
            now,
        };
        let mut published = Vec::new();
        let mut deferred = Vec::new();
        loop {
            let rows = remote_task::candidates(&tx, &page)?;
            let last_page = rows.len() < page.limit;
            for (exec, seq, task) in rows {
                page.after = seq;
                if let Some(task) = marker.publish_one(&tx, exec, task, &mut deferred)? {
                    published.push(task);
                    if published.len() >= limit {
                        break;
                    }
                }
            }
            if last_page || published.len() >= limit {
                break;
            }
        }
        tx.commit()?;
        // A deferral commits its new run time, so it records its throttle
        // now, as an inline claim does.
        for activity in &deferred {
            self.metrics.record_rate_limit_throttled(activity);
        }
        Ok(published)
    }

    /// Admit the start of the remote task of `key`, which a serving process
    /// of the build `claimant_build` claimed.
    ///
    /// The serving process runs the body only after an admission. One
    /// `BEGIN IMMEDIATE` transaction applies each gate whose state lives in
    /// this file, with the rules of the inline claim:
    ///
    /// - A passed start or total deadline times the task out
    ///   ([`worker::passed_bound`]).
    /// - A pause of the queue, of the activity or of the run holds the
    ///   task.
    /// - The build of the claimant must be eligible for the run now, with
    ///   the compat pairs that the file holds now.
    /// - The rate limit takes its token here. With no token, the task waits
    ///   for the next one.
    /// - The concurrency cap counts the inline attempts and the admitted
    ///   remote starts of the key. A full key holds the task. A published
    ///   task that no process claims holds no slot, as a Postgres `PENDING`
    ///   row holds none.
    ///
    /// A held task goes back to `PENDING` and spends no attempt, so the next
    /// publish hands it out again. An admitted task records its start time,
    /// and the admission carries the LLM budget of the run. The spend comes
    /// from the ledger of this file. The caps come from the quota that the
    /// decider of the run froze, else from the registry of this process. The
    /// last batch of the run that scheduled an activity sets that quota. An
    /// inline batch clears it. A second call
    /// for the same claim admits it again with the same start time, so a
    /// lost market write repeats nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn admit_remote_start(
        &mut self,
        key: &RemoteKey,
        claimant_build: &str,
    ) -> SqliteResult<RemoteAdmit> {
        let now = (self.now_fn)().as_millisecond();
        let tx = queue::begin_claim(&mut self.conn)?;
        let Some((exec, task)) = remote_task::fenced(&tx, key)? else {
            return Ok(RemoteAdmit::Settled);
        };
        // The quota that the decider of the run froze wins over the
        // registry of this driver, which can lack the type, see `frozen_or`.
        let quota = if let Some(frozen) = remote_task::frozen_run_quota(&tx, exec)? {
            frozen
                .quota
                .map(crate::remote_decision::FrozenQuota::thawed)
        } else {
            let (_, workflow_type, _, _) = remote_task::run_facts(&tx, exec)?;
            self.workflow_policies
                .get(&workflow_type)
                .and_then(|policy| policy.admission().quota)
        };
        if let Some(started_at) = remote_task::started_at(&tx, &task.task_id)? {
            let llm_budget = crate::runtime::llm_budget(&tx, exec, quota.as_ref(), now)?;
            tx.commit()?;
            return Ok(RemoteAdmit::Admitted(RemoteAdmission {
                started_at,
                llm_budget: llm_budget.map(Into::into),
            }));
        }
        if let Some(bound) = worker::passed_bound(&task, now) {
            worker::finalize_timeout_within_tx(&tx, exec, &task, bound)?;
            tx.commit()?;
            self.history_cache.forget(exec);
            return Ok(RemoteAdmit::Settled);
        }
        if remote_task::held(&tx, &task.task_id)?
            || !remote_task::build_eligible(&tx, exec, claimant_build)?
        {
            remote_task::withdraw(&tx, &task.task_id)?;
            tx.commit()?;
            return Ok(RemoteAdmit::Withdrawn);
        }
        let spec = super::activity_spec(&self.activities, &task.name);
        // The serving process checked the labels of its claim. The gate
        // counts the concurrency key here, as a Postgres claim counts it. A
        // full key withdraws the claim with no strike and no attempt.
        let mut rated = task.clone();
        rated.dispatch.required_capabilities = None;
        let gates = dispatch::Gates {
            labels: &HashMap::new(),
            rate: spec.and_then(|spec| spec.dispatch.rate_limit.as_ref()),
            take_token: true,
            cost_held: false,
        };
        match dispatch::gate(&tx, &rated, &gates, now)? {
            dispatch::Verdict::Take => {}
            dispatch::Verdict::Park | dispatch::Verdict::Skip => {
                remote_task::withdraw(&tx, &task.task_id)?;
                tx.commit()?;
                return Ok(RemoteAdmit::Withdrawn);
            }
            dispatch::Verdict::Defer(run_at) => {
                remote_task::withdraw(&tx, &task.task_id)?;
                queue::postpone_task(&tx, &task.task_id, run_at)?;
                tx.commit()?;
                // The start found no rate token, so it records a throttle,
                // as an inline claim does.
                self.metrics.record_rate_limit_throttled(&task.name);
                return Ok(RemoteAdmit::Withdrawn);
            }
        }
        remote_task::mark_started(&tx, &task.task_id, now)?;
        let llm_budget = crate::runtime::llm_budget(&tx, exec, quota.as_ref(), now)?;
        tx.commit()?;
        Ok(RemoteAdmit::Admitted(RemoteAdmission {
            started_at: now,
            llm_budget: llm_budget.map(Into::into),
        }))
    }

    /// Take back the admission of the remote task of `key`. Returns `false`
    /// when this file did not admit the claim, or the claim is no longer
    /// current.
    ///
    /// The market calls it when the row of an admitted task is `PENDING`.
    /// An unclaim won the row after this file admitted the start. A put back
    /// at the end of the grace wait does that, and so does a sweep of a dead
    /// claimant. An unclaim changes only a row with no admission, and a
    /// claimant runs a body only after it reads the admission on its row. So
    /// no body runs under an admission that no row holds.
    ///
    /// The task goes back to `PENDING` in this file with no reclaim and no
    /// spent attempt, as a withdraw at the start does. It then holds no slot
    /// of its key, and its rate token goes back. The next publish hands it
    /// out again, and the next claim passes each gate again.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn revoke_remote_admission(&mut self, key: &RemoteKey) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        let tx = queue::begin_claim(&mut self.conn)?;
        let Some((_, task)) = remote_task::fenced(&tx, key)? else {
            return Ok(false);
        };
        if remote_task::started_at(&tx, &task.task_id)?.is_none() {
            return Ok(false);
        }
        worker::refund_remote_token(&tx, &task, now)?;
        remote_task::withdraw(&tx, &task.task_id)?;
        tx.commit()?;
        Ok(true)
    }

    /// The remote tasks that are `RUNNING`, oldest first.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn remote_running_tasks(&self) -> SqliteResult<Vec<RemoteRunning>> {
        remote_task::running(&self.conn)
    }

    /// Finalize the sealed result of a remote attempt. Returns `false` when
    /// the claim of the result is no longer current. A return, a reset, an
    /// operator fail-now or a close of the run can take the task.
    ///
    /// A result past the total deadline of its publish records its attempt
    /// on the recorder of this runtime, also when another path took its
    /// claim. Each such attempt records once, see [`worker::apply_remote`].
    ///
    /// The runtime opens the result with its codecs first. A result that
    /// does not open fails the attempt with `PayloadDecodeFailed`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn apply_remote_result(&mut self, result: &RemoteResult) -> SqliteResult<bool> {
        let result = &remote_wire::open_result(&self.payload_codecs, result.clone());
        let now_fn = Arc::clone(&self.now_fn);
        let failure_now = move || now_fn().as_millisecond();
        let offloader = self.payload_offloader.clone();
        let codecs = self.payload_codecs.clone();
        let store = offloader.as_deref().map(|offloader| worker::ResultStore {
            offloader,
            codecs: &codecs,
        });
        let metrics = Arc::clone(&self.metrics);
        let write_ledger = self.write_ledger.clone();
        let breakers = Arc::clone(&self.breakers);
        let local = worker::RemoteApplyLocal {
            metrics: metrics.as_ref(),
            breakers: &breakers,
            write_ledger: write_ledger.as_ref(),
        };
        let applied = worker::apply_remote(
            &mut self.conn,
            &self.activities,
            (store, local),
            result,
            &failure_now,
        )
        .await?;
        if let Some(exec) = applied {
            self.history_cache.forget(exec);
        }
        Ok(applied.is_some())
    }

    /// Time out the remote task of `key` when a deadline passed. Returns
    /// `false` when no deadline passed, or the claim is no longer current.
    ///
    /// The Postgres timeout scanner times out a `PENDING` row past its
    /// start or total deadline, whether a worker polls or not. It also
    /// times out a `RUNNING` row past its total deadline. A remote task
    /// waits in the market, where no inline claim reads its deadlines. So
    /// the market asks here.
    ///
    /// A task that no process `claimed` gets the rule of the inline claim,
    /// [`worker::passed_bound`]. A claimed task started, so only its total
    /// deadline applies. The finalize is that of the inline claim. A late
    /// result of the claim then changes nothing.
    ///
    /// An operator pause never reaches this call with a held task that no
    /// file admitted. The pause puts such a task back to `PENDING`, so its
    /// fence fails here. The hold rules of a `PENDING` task then apply.
    ///
    /// A paused run times out no task here. The Postgres scanner skips each
    /// task of a `PAUSED` run, an admitted one too. The resume then moves its
    /// total deadline by the pause span.
    ///
    /// The total deadline timeout of an admitted claim counts one failure on
    /// the breaker of this runtime. Its body started, and the serving process
    /// cannot see the deadline in force. The timeout also records one failed
    /// attempt on the recorder of this runtime, as the Postgres timeout
    /// enforcer records it. Its transaction marks the claim, so the late
    /// result of the claim records no second attempt.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn expire_remote_task(&mut self, key: &RemoteKey, claimed: bool) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let Some((exec, task, bound)) = expiry_of(&tx, key, claimed, now)? else {
            return Ok(false);
        };
        let started_at = if claimed {
            crate::remote_task::started_at(&tx, &task.task_id)?
        } else {
            None
        };
        let total = bound == autumn_harvest::TimeoutType::ScheduleToClose;
        // The expiry records the attempt of a started claim below. The mark
        // keeps the late result of the claim from recording it again.
        if started_at.is_some() && total {
            remote_task::mark_attempt_recorded(&tx, &task.task_id)?;
        }
        worker::finalize_timeout_within_tx(&tx, exec, &task, bound)?;
        tx.commit()?;
        self.history_cache.forget(exec);
        // A started body ran past the total deadline in force. The breaker
        // counts that timeout once, as the Postgres timeout enforcer counts
        // a timeout of a started handler. The late result of the claim then
        // changes nothing, and the serving process counts nothing for it.
        // The timed-out attempt records here once, for the same reason.
        if let (Some(started_at), true) = (started_at, total) {
            worker::DriverBreaker {
                breakers: &self.breakers,
                metrics: self.metrics.as_ref(),
                name: &task.name,
            }
            .count_failure();
            let ran = u64::try_from(now.saturating_sub(started_at)).unwrap_or(0);
            worker::record_expired_attempt(
                self.metrics.as_ref(),
                &task,
                std::time::Duration::from_millis(ran),
            );
        }
        Ok(true)
    }

    /// Whether [`expire_remote_task`](Self::expire_remote_task) times out
    /// the remote task of `key` now. The call writes nothing.
    ///
    /// The market asks it before it takes a claimed row from its claimant.
    /// So a paused run, or a deadline that a resume moved, keeps its claim.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn remote_task_expires(&self, key: &RemoteKey, claimed: bool) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        Ok(expiry_of(&self.conn, key, claimed, now)?.is_some())
    }

    /// Put the remote task of `key` back to `PENDING` with one more reclaim,
    /// and record no attempt. Returns `false` when the claim is no longer
    /// current.
    ///
    /// The market calls it when a live claimant gave back its claim at a
    /// stop or a drain deadline. The claimant records the metrics of a body
    /// that ended. A body that the stop cut records none, as before the
    /// stop. A sibling then claims the task.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn return_stopped_remote_task(&mut self, key: &RemoteKey) -> SqliteResult<bool> {
        let tx = self.conn.transaction()?;
        if remote_task::fenced(&tx, key)?.is_none() || !remote_task::give_back(&tx, key)? {
            return Ok(false);
        }
        tx.commit()?;
        Ok(true)
    }

    /// Put the remote task of `key` back to `PENDING` with one more reclaim.
    /// Returns `false` when the claim is no longer current.
    ///
    /// The market calls it when the claimant died, or when the task has no
    /// market row after a grace. The next publish hands it out again.
    ///
    /// A claim that this file admitted started its body, and no result of
    /// it comes. The Postgres timeout enforcer records such an attempt at a
    /// heartbeat or start-to-close timeout. So the reclaim records it here
    /// once, on the recorder of this runtime, see
    /// [`worker::record_reclaimed_attempt`]. Its transaction marks the
    /// claim. The late result of a claimant that comes back then records no
    /// second attempt.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn return_remote_task(&mut self, key: &RemoteKey) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let Some((_, task)) = remote_task::fenced(&tx, key)? else {
            return Ok(false);
        };
        // A claim that another path recorded already records nothing here.
        let record = match remote_task::started_at(&tx, &task.task_id)? {
            Some(started_at)
                if worker::reclaimed_timeout(&task).is_some()
                    && remote_task::mark_unrecorded_attempt(&tx, &task.task_id)? =>
            {
                Some(started_at)
            }
            _ => None,
        };
        if !remote_task::give_back(&tx, key)? {
            return Ok(false);
        }
        tx.commit()?;
        if let Some(started_at) = record {
            let ran = u64::try_from(now.saturating_sub(started_at)).unwrap_or(0);
            worker::record_reclaimed_attempt(
                self.metrics.as_ref(),
                &task,
                std::time::Duration::from_millis(ran),
            );
        }
        Ok(true)
    }

    /// Put the remote task of `key` back to `PENDING` with one more reclaim,
    /// after the market took its claim for an expiry that then timed out
    /// nothing. Returns `false` when the claim is no longer current.
    ///
    /// The market asks [`remote_task_expires`](Self::remote_task_expires),
    /// takes the claim with the reason `expired`, and then calls
    /// [`expire_remote_task`](Self::expire_remote_task). A pause or a resume
    /// between the ask and the expiry makes the expiry time out nothing.
    /// The claim row still says `expired`, so a late body of the claimant
    /// records no attempt and reports nothing to its breaker. So this call
    /// records them, as the expiry would have. An admitted claim started its
    /// body, and the take cut it. The call counts one failure on the breaker
    /// of this runtime and records the timed-out attempt once. A claim that
    /// no file admitted ran no body, so it records nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn return_expired_remote_task(&mut self, key: &RemoteKey) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let Some((_, task)) = remote_task::fenced(&tx, key)? else {
            return Ok(false);
        };
        let started_at = remote_task::started_at(&tx, &task.task_id)?;
        // A claim that another path recorded already records no attempt.
        let record = match started_at {
            Some(started_at) if remote_task::mark_unrecorded_attempt(&tx, &task.task_id)? => {
                Some(started_at)
            }
            _ => None,
        };
        if !remote_task::give_back(&tx, key)? {
            return Ok(false);
        }
        tx.commit()?;
        if started_at.is_some() {
            worker::DriverBreaker {
                breakers: &self.breakers,
                metrics: self.metrics.as_ref(),
                name: &task.name,
            }
            .count_failure();
        }
        if let Some(started_at) = record {
            let ran = u64::try_from(now.saturating_sub(started_at)).unwrap_or(0);
            worker::record_expired_attempt(
                self.metrics.as_ref(),
                &task,
                std::time::Duration::from_millis(ran),
            );
        }
        Ok(true)
    }

    /// Put the remote task of `key` back to `PENDING` with one more reclaim,
    /// and give back the rate token of its admission. Returns `false` when
    /// the claim is no longer current.
    ///
    /// The market calls it for a returned row with no admission. Its
    /// claimant ran no body: it gave back the claim before it read an
    /// admission, or it stopped before the body. A Postgres drain release
    /// of a handler that never ran gives back its token too. A task that
    /// this file did not admit took no token, so none goes back.
    ///
    /// An admitted task started, so only its total deadline applies to it.
    /// Its claimant gives it back unrun when it reads the admission past
    /// that deadline. The task then times out with `ScheduleToClose`, as
    /// the Postgres scanner times out a `RUNNING` row. A `PAUSED` run times
    /// out no task here, as in [`Self::expire_remote_task`]. The rule is
    /// that of each finalize on the remote path, see
    /// [`worker::refresh_close_deadline`].
    ///
    /// The claimant reads its own clock and the deadline of the publish. A
    /// clock skew, a pause or a resume that moved the deadline can make it
    /// refuse a live admission. This clock and the stored deadline decide. An
    /// admitted task that goes back here keeps no start deadline. So the
    /// next publish hands it out again, and no `ScheduleToStart` timeout
    /// comes for a task that started.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn return_unrun_remote_task(&mut self, key: &RemoteKey) -> SqliteResult<bool> {
        self.return_unrun(key, false)
    }

    /// Put the remote task of `key` back to `PENDING` as
    /// [`return_unrun_remote_task`](Self::return_unrun_remote_task) does,
    /// but keep its start deadline. Returns `false` when the claim is no
    /// longer current.
    ///
    /// The market calls it for a returned row whose claimant released the
    /// claim unrun at a stop or a drain, or could not run it. No body ran.
    /// The Postgres `release_unstarted_claim` keeps the start deadline of
    /// such a task too. So a task that nobody starts in time still times out
    /// with `ScheduleToStart` at the next publish. The token of an admission
    /// goes back, and a passed total deadline times the task out here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn release_unstarted_remote_task(&mut self, key: &RemoteKey) -> SqliteResult<bool> {
        self.return_unrun(key, true)
    }

    /// The body of [`return_unrun_remote_task`](Self::return_unrun_remote_task)
    /// and [`release_unstarted_remote_task`](Self::release_unstarted_remote_task).
    /// `keep_start` keeps the start deadline of an admitted task.
    fn return_unrun(&mut self, key: &RemoteKey, keep_start: bool) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        let tx = queue::begin_claim(&mut self.conn)?;
        let Some((exec, mut task)) = remote_task::fenced(&tx, key)? else {
            return Ok(false);
        };
        let admitted = remote_task::started_at(&tx, &task.task_id)?.is_some();
        worker::refund_remote_token(&tx, &task, now)?;
        if admitted {
            task.schedule_to_start_at = None;
            worker::refresh_close_deadline(&tx, &mut task)?;
            if let Some(bound) = worker::passed_bound(&task, now) {
                worker::finalize_timeout_within_tx(&tx, exec, &task, bound)?;
                tx.commit()?;
                self.history_cache.forget(exec);
                return Ok(true);
            }
        }
        if !remote_task::give_back(&tx, key)? {
            return Ok(false);
        }
        if admitted && !keep_start {
            remote_task::clear_start_deadline(&tx, &task.task_id)?;
        }
        tx.commit()?;
        Ok(true)
    }

    /// Store the sealed `details` as the heartbeat of the remote task of
    /// `key`, while its claim is current. A returned task then starts its
    /// next attempt from the last checkpoint of the dead claimant.
    ///
    /// Returns `false` when the claim is no longer current, or when the
    /// details do not open with the codecs of the runtime. The stored
    /// checkpoint then stays.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn record_remote_heartbeat(
        &mut self,
        key: &RemoteKey,
        details: &serde_json::Value,
    ) -> SqliteResult<bool> {
        if remote_task::fenced(&self.conn, key)?.is_none() {
            return Ok(false);
        }
        let details = match remote_wire::open_heartbeat(&self.payload_codecs, details) {
            Ok(details) => details,
            Err(error) => {
                tracing::warn!(
                    task_id = %key.task_id,
                    error_kind = autumn_harvest::codec_rotation::sweep_error_kind(&error),
                    "a remote heartbeat could not be decoded"
                );
                return Ok(false);
            }
        };
        queue::record_heartbeat(&self.conn, &key.task_id, &details)?;
        Ok(true)
    }

    /// Fail the remote task of `key` as a poison pill, and fail its run.
    /// Returns `false` when the claim is no longer current.
    ///
    /// The Postgres reclaimer quarantines an orphan the same way. One
    /// transaction writes an activity dead letter with `error` and records
    /// the failed attempt. It marks the task `FAILED`, and seals the run
    /// `FAILED` with `WorkflowFailed`. So the workflow code cannot catch the
    /// failure and go on. The seal writes no second dead letter, as the
    /// Postgres reclaimer writes one row. After the commit, the call records
    /// the failed terminal of the run and the `harvest.task.quarantined`
    /// counter, as the Postgres reclaimer records both. No later drive
    /// records the terminal again.
    ///
    /// The dead letter keeps one envelope layer of the input, under the
    /// shared `dead_letter_input` rule.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn quarantine_remote_task(&mut self, key: &RemoteKey, error: &str) -> SqliteResult<bool> {
        let now = (self.now_fn)();
        let Some((exec, task)) = remote_task::fenced(&self.conn, key)? else {
            return Ok(false);
        };
        let event = WorkflowEvent::workflow_failed(error.to_owned());
        let seal = FailSeal {
            exec,
            event: &event,
            error,
            now: now.as_millisecond(),
            closed_at: now.as_millisecond(),
            dead_letter: DeadLetter::Skip,
        };
        let codecs = self.payload_codecs.clone();
        let failed_at = now.as_microsecond();
        let sealed = self.seal_failed_after(&seal, |tx| {
            let Some((_, task)) = remote_task::fenced(tx, key)? else {
                return Ok(false);
            };
            remote_task::dead_letter(tx, &codecs, &task.task_id, error, failed_at)?;
            let envelope = failure::ActivityFailure::non_retryable(POISON_PILL_ERROR_TYPE, error)
                .into_error_payload();
            let attempt = task.attempt.saturating_add(1);
            store::record_attempt(tx, exec, &task.name, attempt, &Err(envelope.clone()))?;
            queue::fail_remote(tx, &task.task_id, &envelope)?;
            Ok(true)
        })?;
        if sealed {
            tracing::warn!(%exec, %error, "a remote task crashed its claimants; failing the run");
            self.history_cache.forget(exec);
            self.record_call_seal(exec, autumn_harvest::telemetry::WorkflowStatus::Failed);
            self.metrics.record_task_quarantined(
                &task.queue,
                autumn_harvest::poison_pill::QUARANTINE_REASON,
            );
        }
        Ok(sealed)
    }
}

/// The run, the task and the passed deadline of the remote task of `key`,
/// when an expiry times it out at `now`.
///
/// The claim must be current, and the run must not be paused. A task that
/// a process `claimed` started, so only its total deadline applies.
fn expiry_of(
    conn: &rusqlite::Connection,
    key: &RemoteKey,
    claimed: bool,
    now: i64,
) -> SqliteResult<
    Option<(
        autumn_harvest::ExecutionId,
        crate::queue::ClaimedTask,
        autumn_harvest::TimeoutType,
    )>,
> {
    let Some((exec, mut task)) = remote_task::fenced(conn, key)? else {
        return Ok(None);
    };
    if store::execution_state(conn, exec)? == crate::pause::PAUSED_STATE {
        return Ok(None);
    }
    if claimed {
        task.schedule_to_start_at = None;
    }
    Ok(worker::passed_bound(&task, now).map(|bound| (exec, task, bound)))
}

/// What a publish reads to mark one task remote.
struct Publisher<'a> {
    activities: &'a HashMap<String, crate::runtime::spec::ActivitySpec>,
    codecs: &'a autumn_harvest::payload_codec::PayloadCodecs,
    worker_id: &'a str,
    defaults: &'a autumn_harvest::run_defaults::RunDefaultsCache,
    /// Whether the driver has a payload store. A writer task then stores
    /// its result out of line.
    stores_results: bool,
    /// The clock of the publish.
    now: i64,
}

impl Publisher<'_> {
    /// The size past which the driver takes a result out of line. The result
    /// of a writer task that the driver stores goes out of line at any size.
    fn offload_of(
        &self,
        tx: &rusqlite::Transaction<'_>,
        result_writer: bool,
    ) -> SqliteResult<Option<u64>> {
        if result_writer && self.stores_results {
            Ok(Some(0))
        } else {
            crate::codec::offload_threshold(tx)
        }
    }

    /// Pass the steps of an inline claim on `task` of the run `exec`, and
    /// mark it remote. `None` when a step settled the task or left it
    /// `PENDING`. A task that waits for a rate token adds its activity name
    /// to `deferred`.
    fn publish_one(
        &self,
        tx: &rusqlite::Transaction<'_>,
        exec: autumn_harvest::ExecutionId,
        mut task: queue::ClaimedTask,
        deferred: &mut Vec<String>,
    ) -> SqliteResult<Option<RemoteTask>> {
        let now = self.now;
        let spec = super::activity_spec(self.activities, &task.name);
        match spec {
            Some(spec) => worker::freeze_defaults_at_claim(
                tx,
                exec,
                &mut task,
                spec,
                self.defaults,
                self.activities,
            )?,
            // No body is registered here. A frozen task still carries its
            // defaults, so it can go.
            None if task.defaults_frozen => {}
            None => return Ok(None),
        }
        if let Some(bound) = worker::passed_bound(&task, now) {
            queue::mark_running(tx, &task.task_id)?;
            worker::finalize_timeout_within_tx(tx, exec, &task, bound)?;
            return Ok(None);
        }
        // The publish also counts the publications of the key that wait for
        // an admission. So one pass never fills the market with a backlog
        // that the admission then withdraws.
        if let (Some(key), Some(cap)) = (
            task.dispatch.concurrency_key.as_deref(),
            task.dispatch.concurrency_cap,
        ) {
            let shape = dispatch::KeyShape {
                queue: &task.queue,
                name: &task.name,
                requires: task.dispatch.required_capabilities.as_deref(),
                exec,
            };
            if dispatch::publish_load_of_key(tx, key, &shape, now)? >= i64::from(cap) {
                return Ok(None);
            }
        }
        let mut unlabelled = task.clone();
        unlabelled.dispatch.required_capabilities = None;
        unlabelled.dispatch.concurrency_key = None;
        let gates = dispatch::Gates {
            labels: &HashMap::new(),
            rate: spec.and_then(|spec| spec.dispatch.rate_limit.as_ref()),
            take_token: false,
            cost_held: false,
        };
        match dispatch::gate(tx, &unlabelled, &gates, now)? {
            dispatch::Verdict::Take => {}
            dispatch::Verdict::Park | dispatch::Verdict::Skip => return Ok(None),
            dispatch::Verdict::Defer(run_at) => {
                queue::postpone_task(tx, &task.task_id, run_at)?;
                deferred.push(task.name);
                return Ok(None);
            }
        }
        let (workflow_id, workflow_type, tenant, stored_headers) =
            remote_task::run_facts(tx, exec)?;
        let max_attempts = task
            .max_attempts
            .or_else(|| spec.map(|spec| spec.max_attempts))
            .unwrap_or(1)
            .max(1);
        // A header cell that does not decode fails only the attempt of
        // this task, as the Postgres worker fails a claimed task. The
        // other tasks of the pass still go. The task carries the stored
        // cell, so the market never holds the decoded headers.
        if let Err(error) = self.codecs.decode_headers_opt(stored_headers.as_ref()) {
            let failed = worker::UndecodableTask {
                exec_id: exec,
                task: &task,
                max_attempts,
                worker_id: self.worker_id,
            };
            failed.fail_within_tx(tx, &error, now)?;
            return Ok(None);
        }
        remote_task::mark_remote(tx, &task.task_id, now)?;
        let claim_order =
            crate::fairness::task_claim_order(tx, &exec.to_string(), &task.task_id, &task.queue)?;
        Ok(Some(RemoteTask {
            task_id: task.task_id,
            exec_id: exec,
            activity_id: task.activity_id,
            name: task.name,
            queue: task.queue,
            input: task.input,
            attempt: task.attempt,
            reclaims: task.reclaims,
            max_attempts,
            retry_policy: task.retry_policy,
            start_to_close_ms: task.start_to_close_ms,
            schedule_to_close_at: task.schedule_to_close_at,
            schedule_to_start_at: task.schedule_to_start_at,
            heartbeat_timeout_ms: task.dispatch.heartbeat_timeout_ms,
            heartbeat_details: task.heartbeat_details,
            last_error: task.last_error,
            workflow_id,
            workflow_type,
            tenant,
            context_headers: stored_headers,
            published_at: now,
            builds: crate::build_routing::allowed_builds_of_run(tx, exec)?,
            result_offload_bytes: self.offload_of(tx, task.result_writer)?,
            required_capabilities: task.dispatch.required_capabilities,
            claim_order,
        }))
    }
}
