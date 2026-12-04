//! The candidate row, the scan cursor and the retention lease guard.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(feature = "db")]
use diesel::prelude::*;
#[cfg(feature = "db")]
use diesel::sql_types::{Interval, Nullable, Text, Timestamptz, Uuid as SqlUuid};
#[cfg(feature = "db")]
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

#[cfg(feature = "db")]
use crate::schema::harvest_workflow_executions;
use crate::types::ShardId;

#[cfg(feature = "db")]
#[derive(Debug, Default)]
pub(super) struct ShardTickOutcome {
    pub(super) candidate_count: usize,
    pub(super) deleted_count: usize,
    pub(super) oldest_age_secs_skipped: Option<u64>,
    pub(super) next_cursor: Option<RetentionScanCursor>,
    /// Per-workflow-type deletion counts (real deletes and dry-run
    /// would-deletes). Issue #737.
    pub(super) deleted_by_workflow: BTreeMap<String, u64>,
    /// Number of execution summaries created (demoted) this tick (issue #752).
    /// Real deletes only — dry-run creates no summaries.
    pub(super) summarized_count: usize,
}

#[cfg(feature = "db")]
#[derive(Debug, QueryableByName)]
pub(super) struct CandidateExecution {
    #[diesel(sql_type = SqlUuid)]
    pub(super) id: uuid::Uuid,
    #[diesel(sql_type = Text)]
    pub(super) workflow_name: String,
    #[diesel(sql_type = Text)]
    pub(super) workflow_id: String,
    #[diesel(sql_type = Text)]
    pub(super) state: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
    pub(super) context_headers: Option<serde_json::Value>,
    /// Non-null: the scan filters `completed_at IS NOT NULL`. A NULL fails the
    /// load with an error, not a panic (issue #1821).
    #[diesel(sql_type = Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    pub(super) completed_at: Timestamp,
    /// Legal-hold columns (issue #747), read only for the per-candidate skip
    /// gate. The SELECT's WHERE clause is intentionally NOT changed — the gate
    /// is evaluated in Rust so the two-variant bind numbering stays stable.
    #[diesel(sql_type = Nullable<Timestamptz>) ]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub(super) legal_hold_set_at: Option<Timestamp>,
    #[diesel(sql_type = Nullable<Timestamptz>) ]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub(super) legal_hold_until: Option<Timestamp>,
    /// Deadline-aware replay budget (issue #772), carried into the pre-deletion
    /// archive document. A completed/continued run can record a
    /// `SideEffectRecorded{Now}` deadline probe. This budget lets that run
    /// replay cleanly from cold storage. The archive is the last surviving
    /// copy; the row is deleted moments after.
    #[diesel(sql_type = Nullable<Interval>) ]
    #[diesel(deserialize_as = crate::time::sql::NullablePgDuration)]
    pub(super) execution_timeout: Option<jiff::SignedDuration>,
    #[diesel(sql_type = Nullable<Timestamptz>) ]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub(super) deadline_at: Option<Timestamp>,
    /// Spawning-parent id (issue #698), carried into the pre-deletion archive
    /// document like `execution_timeout`/`deadline_at`. The archived history of
    /// a parent-aware child then round-trips its `parent_execution_id`. It
    /// replays cleanly from cold storage and does not false-report
    /// non-determinism. `parent_id` lives in no `WorkflowEvent`, so the archive
    /// is the last surviving copy of it before the row is deleted.
    #[diesel(sql_type = Nullable<SqlUuid>) ]
    pub(super) parent_id: Option<uuid::Uuid>,
    /// Task queue (issue #798), carried into the pre-deletion archive document
    /// like `context_headers`/`parent_id`. A workflow that branches on
    /// `ctx.queue_name()` then replays cleanly from cold storage, not under
    /// `""`. The live worker sets it from the claimed task row. So it lives in
    /// no `WorkflowEvent`, and the archive is its last surviving copy.
    #[diesel(sql_type = Text)]
    pub(super) queue_name: String,
    /// Start source and predecessor (issue #2082), carried into the archive
    /// document. The archive is the last copy of them once the row is deleted.
    #[diesel(sql_type = Nullable<Text>)]
    pub(super) start_source: Option<String>,
    #[diesel(sql_type = Nullable<SqlUuid>)]
    pub(super) continued_from_exec_id: Option<uuid::Uuid>,
    /// Stored tenant (issue #1977). It selects a per-tenant retention override.
    #[diesel(sql_type = Nullable<Text>)]
    pub(super) tenant: Option<String>,
}

#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct RetentionScanCursor {
    pub(super) completed_at: Timestamp,
    pub(super) id: uuid::Uuid,
}

#[cfg(feature = "db")]
pub(super) struct RetentionLeaseGuard {
    pub(super) pool: crate::worker::DbPool,
    /// The shard the tick fenced. The release fences it again (issue #1823).
    pub(super) fence_key: ShardId,
    pub(super) lease_id: String,
    pub(super) active_ids: Arc<Mutex<Vec<uuid::Uuid>>>,
    pub(super) active: bool,
}

#[cfg(feature = "db")]
impl Drop for RetentionLeaseGuard {
    fn drop(&mut self) {
        if self.active {
            let pool = self.pool.clone();
            let lease_id = self.lease_id.clone();
            // A panic here during unwinding aborts the process (issue #1821).
            // A poisoned list is still a valid list, so recover it.
            let ids = self
                .active_ids
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            // `tokio::spawn` panics without a runtime. Skip the release instead.
            // The rows then keep the lease, as they do after a process crash.
            let Ok(runtime) = tokio::runtime::Handle::try_current() else {
                return;
            };
            if !ids.is_empty() {
                let fence_key = self.fence_key;
                runtime.spawn(release_retention_leases(pool, fence_key, lease_id, ids));
            }
        }
    }
}

/// Clear the retention lease `lease_id` from the executions `ids`.
///
/// A dropped retention tick calls it from a detached task. Best effort: a
/// row that keeps its lease is recovered as after a process crash.
///
/// The tick's own fence is gone by then, so the release takes a new one on
/// `fence_key` (issue #1823). A fenced or held shard keeps its leases, and
/// a lost guard stops the write.
#[cfg(feature = "db")]
#[doc(hidden)]
pub async fn release_retention_leases(
    pool: crate::worker::DbPool,
    fence_key: ShardId,
    lease_id: String,
    ids: Vec<uuid::Uuid>,
) {
    let fence = match crate::replication::begin_fenced_group(&pool, fence_key).await {
        Ok(fence) => fence,
        Err(error) => {
            tracing::warn!(
                shard_id = fence_key.as_i32(),
                %error,
                "retention lease release skipped: this process is fenced; the leases are \
                 recovered as after a crash"
            );
            return;
        }
    };
    let release = async {
        if let Ok(mut conn) = crate::replication::fenced_checkout(&pool).await {
            let _ = diesel::update(
                harvest_workflow_executions::table
                    .filter(harvest_workflow_executions::id.eq_any(ids))
                    .filter(harvest_workflow_executions::sticky_worker_id.eq(Some(lease_id))),
            )
            .set(harvest_workflow_executions::sticky_worker_id.eq::<Option<String>>(None))
            .execute(&mut conn)
            .await;
        }
    };
    let _ = crate::replication::run_fenced_pass(&fence, Box::pin(release)).await;
}
