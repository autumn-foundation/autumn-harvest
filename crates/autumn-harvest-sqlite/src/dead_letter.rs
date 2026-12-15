//! The dead letters of the runs in one file, as on Postgres.

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// One stored dead letter.
///
/// The fields and their order are those of the Postgres `DeadLetter`, so
/// both backends serialize a row to the same JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadLetter {
    /// The id of the dead letter.
    pub id: Uuid,
    /// The id of the task that failed.
    pub original_task_id: Uuid,
    /// The queue of the task.
    pub queue_name: String,
    /// `workflow` or `activity`.
    pub task_type: String,
    /// The run of the task.
    pub workflow_exec_id: Option<Uuid>,
    /// The activity of an activity task.
    pub activity_name: Option<String>,
    /// The input of the task in its stored form.
    pub input: Value,
    /// Why the task failed.
    pub error: String,
    /// The attempts of the task.
    pub attempts: i32,
    /// When the row was written.
    pub failed_at: Timestamp,
    /// The triage owner of the run.
    pub owner: Option<String>,
    /// The triage severity of the run.
    pub severity: Option<String>,
    /// The workflow type of the run.
    pub workflow_name: Option<String>,
    /// The resolved quota key of the run.
    pub quota_key: Option<String>,
}
