//! The pipelined form of a fresh workflow start.
//!
//! The sequential start waits for the reply of each statement before it sends
//! the next one. This module sends the same statements in three round trips:
//!
//! 1. `BEGIN`, the build policy, the admission lock and a probe of the key.
//! 2. The run insert, the start event and the first task.
//! 3. `COMMIT`.
//!
//! The probe selects the form. For a run that holds the key, it is a hint. The
//! run insert keeps its `ON CONFLICT DO NOTHING`, and its reply decides. The
//! insert does not see a reconciled `MIGRATED` seal, so the probe must report
//! one: see [`probe_vacancy`]. `formal/verus/src/start_pipeline.rs` proves that
//! both forms then give the same rows, also when the probe is stale.
//!
//! See [`crate::tx_pipeline`] for the rules of a pipelined transaction.

use diesel::OptionalExtension as _;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl as _;
use jiff::Timestamp;

use super::admission::applicable_quota;
use super::admission::refuse_input_over_cap;
use super::params::RUN_HEAD;
use super::params::StartWorkflowParams;
use super::params::StartedWorkflowExecution;
use super::with_start::lock_execution_admission;
use crate::build_routing::BuildPolicy;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::event::WorkflowEvent;
use crate::models::NewWorkflowExecution;
use crate::queue::EnqueueParams;
use crate::queue::PreparedBatch;
use crate::schema::harvest_workflow_executions;
use crate::store::PreparedAppend;
use crate::tx_pipeline;
use crate::types::ExecutionId;
use crate::types::WorkflowIdReusePolicy;

/// The replies of the first pipeline of a start.
pub(super) struct Opened {
    /// The build policy of the queue. `None` also when it was not asked for.
    pub(super) policy: Option<BuildPolicy>,
    /// No prior run decides this start, as far as the probe saw.
    pub(super) vacant: bool,
}

/// Open the start transaction and take the admission lock of the key.
///
/// The lock serializes this whole admission decision against every other
/// start that races for the same business key (issue #948). It goes out
/// before any occupant read. So the occupant check, the reconciled-seal
/// lookup and the insert are atomic. The active-uniqueness index alone does
/// not serialize them, because it excludes a reconciled seal. See
/// [`lock_execution_admission`] for the race that this closes.
///
/// The probe is a statement of its own after the lock. Its snapshot is then
/// newer than the wait for the lock, so it sees the run of the last holder.
///
/// On `Ok`, the transaction is open. End it with [`tx_pipeline::finish`] or
/// [`tx_pipeline::discard`]. On `Err`, it has ended.
///
/// # Errors
///
/// Returns the first error in statement order.
pub(super) async fn open(
    conn: &mut AsyncPgConnection,
    request: &StartWorkflowParams<'_>,
    read_policy: bool,
) -> HarvestResult<Opened> {
    let start = tx_pipeline::TxStart::open(conn)?;
    let shared: &AsyncPgConnection = conn;
    let policy = async {
        if read_policy {
            crate::build_routing::read_build_policy(shared, request.queue_name).await
        } else {
            Ok(None)
        }
    };
    let (begun, policy, locked, vacant) = futures::future::join4(
        start.send(shared),
        policy,
        lock_execution_admission(shared, request.workflow_name, request.workflow_id),
        probe_vacancy(shared, request),
    )
    .await;
    start.check(conn, begun).await?;
    let opened = policy.and_then(|policy| {
        locked?;
        Ok(Opened {
            policy,
            vacant: vacant?,
        })
    });
    match opened {
        Ok(opened) => Ok(opened),
        Err(error) => tx_pipeline::finish(conn, Err(error)).await,
    }
}

/// SQL for [`probe_vacancy`].
///
/// The states are literals. A generic plan can then prove the predicate of
/// the partial active-key index, and read one index entry. The second
/// lookup runs only for a policy that reads a reconciled seal.
const VACANCY_SQL: &str = "SELECT CASE \
     WHEN EXISTS ( \
         SELECT 1 FROM harvest_workflow_executions \
         WHERE workflow_name = $1 AND workflow_id = $2 \
           AND state NOT IN ('CONTINUED_AS_NEW', 'TERMINATED') \
           AND migrated_run_terminal_at IS NULL \
     ) THEN false \
     WHEN $3 THEN NOT EXISTS ( \
         SELECT 1 FROM harvest_workflow_executions \
         WHERE workflow_name = $1 AND workflow_id = $2 \
           AND state = 'MIGRATED' AND migrated_run_terminal_at IS NOT NULL \
     ) \
     ELSE true END AS vacant";

/// Whether no prior run decides this start. It takes no lock.
///
/// The insert sees each run that occupies the key, so a stale reply costs time
/// only. It does not see a reconciled `MIGRATED` seal (issue #1317). Two reuse
/// policies must refuse or attach to one, so the probe reads it for them. The
/// admission lock does not stop the writer of a seal. That writer needs an
/// occupied key first, and the first lookup reports that key as not vacant.
async fn probe_vacancy(
    shared: &AsyncPgConnection,
    request: &StartWorkflowParams<'_>,
) -> HarvestResult<bool> {
    #[derive(diesel::QueryableByName)]
    struct Vacancy {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        vacant: bool,
    }
    let mut shared = shared;
    let reads_seals = matches!(
        request.reuse_policy,
        WorkflowIdReusePolicy::RejectDuplicate | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
    );
    diesel::sql_query(VACANCY_SQL)
        .bind::<diesel::sql_types::Text, _>(request.workflow_name)
        .bind::<diesel::sql_types::Text, _>(request.workflow_id)
        .bind::<diesel::sql_types::Bool, _>(reads_seals)
        .cache_prepared()
        .get_result::<Vacancy>(&mut shared)
        .await
        .map(|row| row.vacant)
        .map_err(database_error)
}

/// Insert the run of a fresh start. `None` means that another run holds the
/// key or the id, and that the statement wrote nothing.
///
/// `ON CONFLICT DO NOTHING` has no target. Postgres then arbitrates against
/// the partial unique index from the continue-as-new migration. That index
/// covers only a run whose state is not sealed (`CONTINUED_AS_NEW` or
/// `TERMINATED`). So a sealed chain or reset source does not block the reuse
/// of its `(workflow_name, workflow_id)`.
///
/// Each absent option binds `NULL`, so the insert has one text, and the
/// connection caches it (issue #2651).
pub(super) async fn insert_run(
    shared: &AsyncPgConnection,
    row: &NewWorkflowExecution<'_>,
) -> HarvestResult<Option<StartedWorkflowExecution>> {
    let mut shared = shared;
    diesel::insert_into(harvest_workflow_executions::table)
        .values(row)
        .on_conflict_do_nothing()
        .returning(RUN_HEAD)
        .cache_prepared()
        .get_result(&mut shared)
        .await
        .optional()
        .map(|head| head.map(StartedWorkflowExecution::created))
        .map_err(database_error)
}

/// Whether a fresh start needs nothing between its three inserts.
///
/// Each condition here has a statement or a refusal between the run insert
/// and the commit of the sequential form. Such a start takes that form, so
/// the order of its checks stays the same.
pub(super) fn is_plain(
    request: &StartWorkflowParams<'_>,
    now: Timestamp,
    quota_policy: Option<crate::quota::QuotaPolicy>,
    quota_key: Option<&str>,
) -> bool {
    // The carryover read of a schedule slot.
    let reads_carryover = request.schedule_id.is_some() && request.scheduled_for.is_some();
    let supersedes =
        request.concurrency_on_conflict.is_cancel_running() && request.concurrency_key.is_some();
    !reads_carryover
        && !supersedes
        && applicable_quota(quota_policy, quota_key).is_none()
        && request.start_at.is_none_or(|start_at| start_at >= now)
        && refuse_input_over_cap(request).is_ok()
}

/// The three inserts of a fresh start.
pub(super) struct FreshStart<'a> {
    pub(super) row: &'a NewWorkflowExecution<'a>,
    pub(super) events: &'a [WorkflowEvent],
    pub(super) task: &'a EnqueueParams,
}

/// How [`FreshStart::send`] left the transaction.
pub(super) enum Attempt {
    /// It ended. The result is the result of the start.
    Ended(HarvestResult<StartedWorkflowExecution>),
    /// It is open, it holds the admission lock and it has no write. The
    /// sequential form decides the start.
    Undecided,
}

impl FreshStart<'_> {
    /// Send the inserts in one pipeline, then commit.
    ///
    /// Call it in the transaction of [`open`]. `admit` is the admission gate.
    /// It runs once the inserts are ready, so a refusal is counted once.
    ///
    /// A conflict rolls the pipeline back. The event and the task can be in
    /// that pipeline with no error. The id of the start can name a run that
    /// exists, and the partitioned layout has no foreign key on an event. So
    /// the reply of the run insert decides, and no later reply can.
    pub(super) async fn send(
        self,
        conn: &mut AsyncPgConnection,
        request: &StartWorkflowParams<'_>,
        codecs: &crate::payload_codec::PayloadCodecs,
        admit: impl FnOnce() -> HarvestResult<()>,
    ) -> Attempt {
        let exec_id = ExecutionId::from_uuid(self.row.id);
        // A codec error, a bad key or a fence takes the sequential form. That
        // form reports it only for a start that creates a run.
        let (Ok(Some(append)), Ok(Some(batch))) = (
            PreparedAppend::new(conn, exec_id, self.events, 0, codecs),
            PreparedBatch::new(conn, std::slice::from_ref(self.task)),
        ) else {
            return Attempt::Undecided;
        };
        let written = match admit() {
            Ok(()) => insert_all(conn, self.row, append, batch).await,
            Err(refusal) => Err(refusal),
        };
        match written {
            Ok(Some(started)) => Attempt::Ended(tx_pipeline::finish(conn, Ok(started)).await),
            Err(error) => Attempt::Ended(tx_pipeline::finish(conn, Err(error)).await),
            // The rollback released the lock, so open the transaction again.
            Ok(None) => match reopen(conn, request).await {
                Ok(()) => Attempt::Undecided,
                Err(error) => Attempt::Ended(Err(error)),
            },
        }
    }
}

/// Roll back, then open the start transaction again for the sequential form.
async fn reopen(
    conn: &mut AsyncPgConnection,
    request: &StartWorkflowParams<'_>,
) -> HarvestResult<()> {
    tx_pipeline::discard(conn).await?;
    open(conn, request, false).await.map(|_| ())
}

/// Send the run, its event and its task in one pipeline.
///
/// `None` means that the run insert wrote nothing. No wake is staged then,
/// and no hint is recorded, because the caller rolls back.
///
/// # Errors
///
/// Returns the first error in statement order. A later one is only the
/// aborted-transaction error.
async fn insert_all(
    conn: &mut AsyncPgConnection,
    row: &NewWorkflowExecution<'_>,
    append: PreparedAppend<'_>,
    batch: PreparedBatch<'_>,
) -> HarvestResult<Option<StartedWorkflowExecution>> {
    let shared: &AsyncPgConnection = conn;
    let (run, events, task) = futures::future::join3(
        insert_run(shared, row),
        append.send(shared),
        batch.send(shared),
    )
    .await;
    let Some(started) = run? else {
        return Ok(None);
    };
    let (events, task) = (events?, task?);
    append.notify(conn, events).await?;
    batch.announce(conn, task).await?;
    Ok(Some(started))
}
