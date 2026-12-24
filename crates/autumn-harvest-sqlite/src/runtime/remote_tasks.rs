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
use crate::remote_task::{self, RemoteKey, RemoteResult, RemoteRunning, RemoteTask};
use crate::remote_wire;
use crate::{store, worker};

use super::SqliteRuntime;

/// The error type of the `ActivityFailed` of a quarantined remote task. It
/// is the name of the Postgres poison-pill dead-letter reason.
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
    /// Each task passes the steps of an inline claim first. A task past its
    /// start or total deadline times out here. The freeze resolves its
    /// defaults. The concurrency cap and the rate limit gate it. The publish
    /// then marks it `RUNNING` with its publish time. Session tasks never
    /// leave this runtime. With no served list, nothing is published.
    ///
    /// The `requires` labels of a task are not checked: no serving process
    /// reports its labels yet.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn publish_remote_tasks(&mut self, limit: usize) -> SqliteResult<Vec<RemoteTask>> {
        let Some(served) = self.served_queues.clone() else {
            return Ok(Vec::new());
        };
        let now = (self.now_fn)().as_millisecond();
        // A read with no write lock first. Most passes publish nothing.
        if remote_task::candidates(&self.conn, &served, &self.worker_build, now, 1)?.is_empty() {
            return Ok(Vec::new());
        }
        let defaults = Arc::clone(self.run_defaults());
        let tx = queue::begin_claim(&mut self.conn)?;
        let mut published = Vec::new();
        let build = self.worker_build.clone();
        for (exec, mut task) in remote_task::candidates(&tx, &served, &build, now, limit)? {
            let spec = self.activities.get(&task.name);
            match spec {
                Some(spec) => worker::freeze_defaults_at_claim(
                    &tx,
                    exec,
                    &mut task,
                    spec,
                    &defaults,
                    &self.activities,
                )?,
                // No body is registered here. A frozen task still carries its
                // defaults, so it can go.
                None if task.defaults_frozen => {}
                None => continue,
            }
            if let Some(bound) = worker::passed_bound(&task, now) {
                queue::mark_running(&tx, &task.task_id)?;
                worker::finalize_timeout_within_tx(&tx, exec, &task, bound)?;
                continue;
            }
            let mut unlabelled = task.clone();
            unlabelled.dispatch.required_capabilities = None;
            let gates = dispatch::Gates {
                labels: &HashMap::new(),
                rate: spec.and_then(|spec| spec.dispatch.rate_limit.as_ref()),
                take_token: true,
                cost_held: false,
            };
            match dispatch::gate(&tx, &unlabelled, &gates, now)? {
                dispatch::Verdict::Take => {}
                dispatch::Verdict::Park | dispatch::Verdict::Skip => continue,
                dispatch::Verdict::Defer(run_at) => {
                    queue::postpone_task(&tx, &task.task_id, run_at)?;
                    continue;
                }
            }
            let (workflow_id, workflow_type, tenant, stored_headers) =
                remote_task::run_facts(&tx, exec)?;
            let max_attempts = task
                .max_attempts
                .or_else(|| spec.map(|spec| spec.max_attempts))
                .unwrap_or(1)
                .max(1);
            // A header cell that does not decode fails only the attempt of
            // this task, as the Postgres worker fails a claimed task. The
            // other tasks of the pass still go. The task carries the stored
            // cell, so the market never holds the decoded headers.
            match self
                .payload_codecs
                .decode_headers_opt(stored_headers.as_ref())
            {
                Ok(_) => {}
                Err(error) => {
                    let failed = worker::UndecodableTask {
                        exec_id: exec,
                        task: &task,
                        max_attempts,
                        worker_id: &self.worker_id,
                    };
                    failed.fail_within_tx(&tx, &error, now)?;
                    continue;
                }
            }
            remote_task::mark_remote(&tx, &task.task_id, now)?;
            published.push(RemoteTask {
                task_id: task.task_id,
                exec_id: exec,
                activity_id: task.activity_id,
                name: task.name,
                queue: task.queue,
                input: task.input,
                attempt: task.attempt,
                reclaims: task.reclaims,
                max_attempts,
                start_to_close_ms: task.start_to_close_ms,
                schedule_to_close_at: task.schedule_to_close_at,
                schedule_to_start_at: None,
                heartbeat_timeout_ms: task.dispatch.heartbeat_timeout_ms,
                heartbeat_details: task.heartbeat_details,
                last_error: task.last_error,
                workflow_id,
                workflow_type,
                tenant,
                context_headers: stored_headers,
                published_at: now,
                builds: crate::build_routing::allowed_builds_of_run(&tx, exec)?,
            });
        }
        tx.commit()?;
        Ok(published)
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
        let applied = worker::apply_remote(
            &mut self.conn,
            &self.activities,
            store,
            result,
            &failure_now,
        )
        .await?;
        if let Some(exec) = applied {
            self.history_cache.forget(exec);
        }
        Ok(applied.is_some())
    }

    /// Time out the remote task of `key` when a deadline passed. A stub.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn expire_remote_task(&mut self, key: &RemoteKey, claimed: bool) -> SqliteResult<bool> {
        let _ = (key, claimed);
        Ok(false)
    }

    /// Put the remote task of `key` back to `PENDING` with one more reclaim.
    /// Returns `false` when the claim is no longer current.
    ///
    /// The market calls it when the claimant died, or when the task has no
    /// market row after a grace. The next publish hands it out again.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn return_remote_task(&mut self, key: &RemoteKey) -> SqliteResult<bool> {
        remote_task::give_back(&self.conn, key)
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

    /// Fail the remote task of `key` as a poison pill. Returns `false` when
    /// the claim is no longer current.
    ///
    /// One transaction does four writes. It writes an activity dead letter
    /// with `error`, and records the failed attempt. It appends a
    /// non-retryable `ActivityFailed` with the `PoisonPill` error type, and
    /// marks the task `FAILED`. The workflow then sees the failure of its
    /// activity.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn quarantine_remote_task(&mut self, key: &RemoteKey, error: &str) -> SqliteResult<bool> {
        let failed_at = (self.now_fn)().as_microsecond();
        let tx = self.conn.transaction()?;
        let Some((exec, task)) = remote_task::fenced(&tx, key)? else {
            return Ok(false);
        };
        remote_task::dead_letter(&tx, &task.task_id, error, failed_at)?;
        let envelope = failure::ActivityFailure::non_retryable(POISON_PILL_ERROR_TYPE, error)
            .into_error_payload();
        let attempt = task.attempt.saturating_add(1);
        store::record_attempt(&tx, exec, &task.name, attempt, &Err(envelope.clone()))?;
        let parsed = failure::parse_error_payload_full(&envelope);
        store::append_event(
            &tx,
            exec,
            &WorkflowEvent::ActivityFailed {
                activity_id: task.activity_id,
                error: parsed.message,
                attempt,
                error_type: parsed.error_type,
                non_retryable: parsed.non_retryable,
                details: parsed.details,
            },
        )?;
        queue::fail_remote(&tx, &task.task_id, &envelope)?;
        tx.commit()?;
        self.history_cache.forget(exec);
        Ok(true)
    }
}
