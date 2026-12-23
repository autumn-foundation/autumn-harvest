//! Activity tasks that run on another process of a fleet.
//!
//! A Postgres worker claims only the tasks of the queues that it polls. A
//! `SQLite` runtime with a served queue list runs only those tasks inline.
//! See [`SqliteRuntime::set_served_queues`](crate::SqliteRuntime::set_served_queues).
//! Each other task goes to the task market of the fleet:
//!
//! 1. [`publish_remote_tasks`](crate::SqliteRuntime::publish_remote_tasks)
//!    takes the ready tasks of the other queues. It freezes their defaults,
//!    marks them `RUNNING` with a set `remote_at`, and returns them.
//! 2. A serving process runs the body with [`run_remote_task`](crate::run_remote_task)
//!    and posts a [`RemoteResult`].
//! 3. [`apply_remote_result`](crate::SqliteRuntime::apply_remote_result)
//!    finalizes the result in one fenced finalize, as the Postgres worker
//!    finalizes its claim.
//!
//! A [`RemoteKey`] fences each step. It holds the task, the attempt and the
//! reclaim count. A return adds one reclaim, so the result of a returned
//! claim no longer matches, and it changes nothing.
//!
//! A session task never goes to the market. Its session lives on the worker
//! of this runtime, as a Postgres session member is pinned to its worker.

use std::collections::HashMap;

use autumn_harvest::{ActivityExecId, ExecutionId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The fence of one remote claim.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RemoteKey {
    /// The id of the task row.
    pub task_id: String,
    /// The attempts that the task consumed before this claim.
    pub attempt: u32,
    /// The reclaims of the task before this claim.
    pub reclaims: u32,
}

/// One activity task that the market hands to a serving process.
///
/// It holds what the body and its `ActivityContext` need. The serving
/// process does not read the file of the run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteTask {
    /// The id of the task row.
    pub task_id: String,
    /// The run of the task.
    pub exec_id: ExecutionId,
    /// The activity id of the task in the history of its run.
    pub activity_id: ActivityExecId,
    /// The activity name.
    pub name: String,
    /// The queue of the task.
    pub queue: String,
    /// The input of the body.
    pub input: Value,
    /// The attempts that the task consumed before this claim.
    pub attempt: u32,
    /// The reclaims of the task before this claim.
    pub reclaims: u32,
    /// The resolved retry cap.
    pub max_attempts: u32,
    /// The start-to-close budget in milliseconds, if any.
    pub start_to_close_ms: Option<i64>,
    /// The total deadline in epoch milliseconds, if any.
    pub schedule_to_close_at: Option<i64>,
    /// The heartbeat timeout in milliseconds, if any.
    pub heartbeat_timeout_ms: Option<i64>,
    /// The last stored heartbeat of the task.
    pub heartbeat_details: Option<Value>,
    /// The error of the previous attempt.
    pub last_error: Option<String>,
    /// The business workflow id of the run.
    pub workflow_id: String,
    /// The workflow type of the run.
    pub workflow_type: String,
    /// The verified tenant of the run, if any.
    pub tenant: Option<String>,
    /// The ambient context headers of the run.
    pub context_headers: HashMap<String, String>,
    /// When the publish marked the task, in epoch milliseconds.
    pub published_at: i64,
}

impl RemoteTask {
    /// The fence of this claim.
    #[must_use]
    pub fn key(&self) -> RemoteKey {
        RemoteKey {
            task_id: self.task_id.clone(),
            attempt: self.attempt,
            reclaims: self.reclaims,
        }
    }
}

/// The outcome of one remote attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteResult {
    /// The id of the task row.
    pub task_id: String,
    /// The attempts that the task consumed before this claim.
    pub attempt: u32,
    /// The reclaims of the task before this claim.
    pub reclaims: u32,
    /// The worker that ran the body. Its `ActivityStarted` names it.
    pub worker_id: String,
    /// The result of the body, or its encoded failure.
    pub outcome: Result<Value, String>,
    /// The last heartbeat of the attempt, if any.
    pub heartbeat: Option<Value>,
    /// The real runtime of the body in milliseconds.
    pub elapsed_ms: u64,
    /// `true` when the attempt broke its heartbeat timeout.
    pub silent: bool,
}

impl RemoteResult {
    /// The fence of the claim that produced this result.
    #[must_use]
    pub fn key(&self) -> RemoteKey {
        RemoteKey {
            task_id: self.task_id.clone(),
            attempt: self.attempt,
            reclaims: self.reclaims,
        }
    }
}

/// One remote task that is `RUNNING`, with its publish time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteRunning {
    /// The fence of the claim.
    pub key: RemoteKey,
    /// When the publish marked the task, in epoch milliseconds.
    pub published_at: i64,
}
