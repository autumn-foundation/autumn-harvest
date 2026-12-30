//! Dead letter queue (DLQ) operations.
//!
//! Tasks that exhaust all retry attempts are moved to the `harvest_dead_letters`
//! table for post-mortem inspection and potential manual reprocessing. This is
//! the final resting place for permanently failed tasks.
//!
//! Triggers keep the DLQ depth in `harvest_dead_letter_counts`. Each insert
//! and delete statement inserts one delta row, in the transaction of that
//! statement. A writer locks no counter row, so it never waits and never
//! raises a serialization failure.

use crate::schema::harvest_workflow_executions_ext;
use jiff_diesel::ToDiesel;
use std::collections::HashMap;

use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use uuid::Uuid;

use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::{DeadLetter, NewDeadLetter};
use crate::payload_codec::PayloadCodecs;
use crate::queue::{EnqueueParams, TaskType};
use crate::worker::HandlerRegistry;

pub use crate::dlq_model::*;

/// Delegate a `task_type = "CALLBACK"` dead-letter's replay to the
/// completion-delivery redrive primitive (issue #605).
///
/// This makes the generic DLQ replay surface (single-row API, bulk replay, UI)
/// redrive the delivery. It does not fail on the "invalid `task_type`" error of
/// `dead_letter_task_type` (issue #921). The caller's transaction is already
/// open. `completion_callback::redrive_delivery` opens its own nested
/// transaction (a savepoint) on the same connection, which is safe.
///
/// Returns the delivery's own id (`original_task_id`, stable across
/// redrives), not a new task-queue row id. A completion delivery has no
/// task-queue row. So this id is the closest equivalent: "id of the unit of
/// work that now represents this retry."
async fn redrive_callback_dead_letter(
    conn: &mut AsyncPgConnection,
    dead_letter_id: Uuid,
    workflow_exec_id: Option<Uuid>,
    original_task_id: Uuid,
    not_before: Option<Timestamp>,
) -> HarvestResult<Uuid> {
    let exec_id = workflow_exec_id
        .map(crate::types::ExecutionId::from_uuid)
        .ok_or_else(|| {
            HarvestError::Config(format!(
                "dead-letter {dead_letter_id} is a CALLBACK entry with no workflow_exec_id"
            ))
        })?;

    // The callback scanner reads `next_attempt_at` on the host clock.
    let not_before = slot_on_host_clock(conn, not_before).await?;

    match crate::completion_callback::redrive_delivery_at(
        conn,
        exec_id,
        original_task_id,
        not_before,
    )
    .await?
    {
        crate::completion_callback::DeliveryRedriveOutcome::Redriven => Ok(original_task_id),
        crate::completion_callback::DeliveryRedriveOutcome::NotFound => Err(
            HarvestError::NotFound(format!("dead-letter {dead_letter_id}")),
        ),
        crate::completion_callback::DeliveryRedriveOutcome::NotFailed { current_state } => {
            Err(HarvestError::Config(format!(
                "cannot replay dead-letter {dead_letter_id}: completion delivery \
                 {original_task_id} is {current_state}, not FAILED"
            )))
        }
    }
}

/// Move a database-clock spread slot onto the host clock (issue #1832).
///
/// [`spread_schedule`] reads the database clock. The callback scanner
/// compares `next_attempt_at` with the host clock.
async fn slot_on_host_clock(
    conn: &mut AsyncPgConnection,
    not_before: Option<Timestamp>,
) -> HarvestResult<Option<Timestamp>> {
    let Some(at) = not_before else {
        return Ok(None);
    };
    let db_now = crate::queue::db_now(conn).await?;
    Ok(Some(to_host_clock(at, db_now, Timestamp::now())))
}

/// Where a redriven run's timeout window starts (issue #1832).
///
/// `slot` is on the database clock. Two checks read `deadline_at` on
/// different clocks. The claim gate uses the database clock, and the timeout
/// scanner uses the host clock. The later of the two slot readings is due on
/// both clocks, so a window that starts there never expires before the task
/// becomes due. Clock skew can only add time to the window.
#[must_use]
fn deadline_window_start(slot: Timestamp, db_now: Timestamp, host_now: Timestamp) -> Timestamp {
    slot.max(to_host_clock(slot, db_now, host_now))
}

/// [`deadline_window_start`] for an optional slot, with the clocks read now.
async fn deadline_slot(
    conn: &mut AsyncPgConnection,
    not_before: Option<Timestamp>,
) -> HarvestResult<Option<Timestamp>> {
    let Some(slot) = not_before else {
        return Ok(None);
    };
    let db_now = crate::queue::db_now(conn).await?;
    Ok(Some(deadline_window_start(slot, db_now, Timestamp::now())))
}

/// Move a database-clock instant onto the host clock (issue #1832).
///
/// The result is as far after `host_now` as `at` is after `db_now`.
#[must_use]
fn to_host_clock(at: Timestamp, db_now: Timestamp, host_now: Timestamp) -> Timestamp {
    host_now + (at - db_now)
}

/// Give a requeued activity task the key and the current cap of its
/// activity.
///
/// The dead letter stores no key and no cap. Without them the task would
/// claim past the cap of its key. The cap is the effective cap, so an
/// operator override applies. A process with no registry, or one that does
/// not register the activity, leaves the task with no key and no cap.
fn restore_activity_concurrency(
    params: &mut EnqueueParams,
    task_type: TaskType,
    registry: Option<&HandlerRegistry>,
) {
    if task_type != TaskType::Activity {
        return;
    }
    let (Some(registry), Some(name)) = (registry, params.activity_name.as_deref()) else {
        return;
    };
    if let (Some(key), cap) = registry.activity_concurrency(name) {
        params.concurrency_key = Some(key);
        params.max_concurrent = cap;
    }
}

/// The enqueue parameters that put `entry` back on its queue.
///
/// Set `max_attempts` to the recorded attempt count, with a minimum of one.
/// `not_before` sets `scheduled_at`. `None` keeps the immediate default.
///
/// The params carry the decoded input (issue #1979), so a concurrency key
/// resolves against the plaintext. The returned flag says whether the decode
/// worked. When it did not, for example in a process with no codec registry,
/// the params keep the stored bytes, as a replay did before. Call
/// [`seal_requeued_input`] before the enqueue.
fn requeue_params(
    entry: DeadLetter,
    task_type: TaskType,
    not_before: Option<Timestamp>,
    codecs: &PayloadCodecs,
) -> (EnqueueParams, bool) {
    let (input, decoded) = open_dead_letter_input(codecs, entry.input);
    let mut params = EnqueueParams::new(entry.queue_name, task_type, input);
    params.workflow_exec_id = entry.workflow_exec_id;
    params.activity_name = entry.activity_name;
    params.max_attempts = entry.attempts.max(1);
    // The dead letter keeps the run's quota key. A valid quota key is the
    // redriven task's fairness key (issue #1976).
    params.fairness_key = crate::queue_fairness::fairness_key_for(None, entry.quota_key.as_deref());
    if let Some(at) = not_before {
        params.scheduled_at = at;
    }
    (params, decoded)
}

/// Encode a requeued task's input as the enqueue does (issue #1979, issue
/// #2043).
///
/// A task row stores its input in the column form, an activity row too. So
/// the requeued input follows the column switch. Input that was not decoded
/// is already the stored form, so it stays as it is.
fn seal_requeued_input(
    params: &mut EnqueueParams,
    decoded: bool,
    codecs: &PayloadCodecs,
) -> HarvestResult<()> {
    if decoded {
        params.input = codecs.encode_shared_column(&params.input)?;
    }
    Ok(())
}

/// The codec registry a replay decodes with: the handler registry's, else
/// the identity default. With the default, an encrypted entry does not
/// decode, so the replay requeues its stored bytes.
fn replay_codecs(registry: Option<&HandlerRegistry>) -> &PayloadCodecs {
    registry.map_or(&*crate::store::DEFAULT_PAYLOAD_CODECS, |reg| {
        reg.payload_codecs()
    })
}

fn dead_letter_task_type(dead_letter_id: Uuid, task_type: &str) -> HarvestResult<TaskType> {
    if task_type.eq_ignore_ascii_case("workflow") {
        Ok(TaskType::Workflow)
    } else if task_type.eq_ignore_ascii_case("activity") {
        Ok(TaskType::Activity)
    } else {
        Err(HarvestError::Config(format!(
            "dead-letter {dead_letter_id} has invalid task_type '{task_type}'"
        )))
    }
}

/// Insert a task into the dead-letter queue and return the generated DLQ entry ID.
///
/// Denormalizes `workflow_name` and the resolved per-tenant `quota_key` (issue
/// #946) onto the DLQ row itself, via a single indexed point lookup keyed on
/// `entry.workflow_exec_id`. This mirrors the `owner`/`severity` denormalization
/// precedent (issue #372). `max_dead_letters` quota accounting must never
/// depend on the originating execution row, which retention (issue #737) can
/// collect. The central lookup here means no call site of `dead_letter()` has
/// to pass the values in. So every DLQ insertion path gets correct quota
/// bookkeeping for free. When `workflow_exec_id` is `None` (a
/// non-workflow-scoped task), both columns are left `NULL`.
///
/// This form does not encode the input. It stores the input as it arrives,
/// so a stored envelope stays an envelope. Use [`dead_letter_with_codecs`] to
/// honour column encoding (issue #1979).
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on insert failure.
pub async fn dead_letter(
    conn: &mut AsyncPgConnection,
    entry: &NewDeadLetterEntry,
) -> HarvestResult<Uuid> {
    dead_letter_with_codecs(conn, entry, &crate::store::DEFAULT_PAYLOAD_CODECS).await
}

/// [`dead_letter`], encoding the input column with `codecs` (issue #1979).
///
/// `entry.input` may be plaintext or the stored form of a task row. Either
/// way the row gets one envelope layer while column encoding is on.
///
/// # Errors
///
/// As [`dead_letter`], plus a codec error when the input cannot be encoded.
pub async fn dead_letter_with_codecs(
    conn: &mut AsyncPgConnection,
    entry: &NewDeadLetterEntry,
    codecs: &PayloadCodecs,
) -> HarvestResult<Uuid> {
    use crate::schema::harvest_dead_letters;
    use crate::schema::harvest_workflow_executions::dsl as exec_dsl;

    let (workflow_name, quota_key): (Option<String>, Option<String>) =
        if let Some(exec_id) = entry.workflow_exec_id {
            exec_dsl::harvest_workflow_executions
                .find(exec_id)
                .select((
                    exec_dsl::workflow_name,
                    harvest_workflow_executions_ext::quota_key,
                ))
                .first::<(String, Option<String>)>(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?
                .map_or((None, None), |(name, key)| (Some(name), key))
        } else {
            (None, None)
        };

    let row = NewDeadLetter {
        original_task_id: entry.original_task_id,
        queue_name: &entry.queue_name,
        task_type: &entry.task_type,
        workflow_exec_id: entry.workflow_exec_id,
        activity_name: entry.activity_name.as_deref(),
        input: dead_letter_input(codecs, &entry.input)?,
        error: &entry.error,
        attempts: entry.attempts,
        owner: entry.owner.as_deref(),
        severity: entry.severity.as_deref(),
        workflow_name: workflow_name.as_deref(),
        quota_key: quota_key.as_deref(),
    };

    let inserted: Vec<Uuid> = diesel::insert_into(harvest_dead_letters::table)
        .values(&row)
        .returning(harvest_dead_letters::id)
        .get_results(conn)
        .await
        .map_err(crate::error::database_error)?;

    inserted
        .into_iter()
        .next()
        .ok_or_else(|| HarvestError::Database("insert returned no ID".into()))
}

/// The DLQ depth statement of [`dead_letter_count`].
///
/// Triggers on `harvest_dead_letters` keep `harvest_dead_letter_counts`
/// exact. `harvest_dead_letter_depth()` sums its rows.
/// [`fold_dead_letter_counts`] keeps those rows few. So the statement does not
/// read the dead letters. The function is `SECURITY DEFINER`, so a role needs
/// no grant on the counter table.
pub const DLQ_DEPTH_SQL: &str = "SELECT harvest_dead_letter_depth() AS entries";

#[derive(diesel::QueryableByName)]
struct DepthRow {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    entries: i64,
}

/// Count the total number of entries in the dead-letter queue.
///
/// The count is exact, unless a write bypassed the triggers. Then
/// [`recount_dead_letters`] repairs it. It reads the counter of
/// [`DLQ_DEPTH_SQL`], so its cost does not grow with the DLQ.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure.
pub async fn dead_letter_count(conn: &mut AsyncPgConnection) -> HarvestResult<i64> {
    let row: DepthRow = diesel::sql_query(DLQ_DEPTH_SQL)
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(row.entries)
}

/// Run `sql`, a `SELECT` of one counter function, in a `READ COMMITTED`
/// transaction. The level is pinned, not inherited from the session.
async fn counter_call(conn: &mut AsyncPgConnection, sql: &'static str) -> HarvestResult<i64> {
    let mut tx = conn.build_transaction().read_committed();
    let row: DepthRow = Box::pin(tx.run(async |c| {
        diesel::sql_query(sql)
            .get_result::<DepthRow>(c)
            .await
            .map_err(HarvestError::from)
    }))
    .await?;
    Ok(row.entries)
}

/// Fold the free delta rows of the DLQ depth counter into one row.
///
/// Each dead-letter statement adds one delta row. The timeout pass calls this
/// function once per tick, so the gauge reads a few rows. A fold scans the
/// whole counter, so no writer calls it. A row that another open transaction
/// holds stays as it is.
///
/// Returns the count of rows that the fold removed.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure.
pub async fn fold_dead_letter_counts(conn: &mut AsyncPgConnection) -> HarvestResult<i64> {
    counter_call(conn, "SELECT harvest_dead_letter_fold() AS entries").await
}

/// Set the DLQ depth counter to the exact count of `harvest_dead_letters`.
///
/// It repairs a drift: for example after a write with the triggers off, a
/// data-only restore, or a promotion of a logical standby. It locks the DLQ
/// against writes until it commits, and it reads the whole DLQ once.
///
/// Returns the exact count.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure or a lock timeout.
pub async fn recount_dead_letters(conn: &mut AsyncPgConnection) -> HarvestResult<i64> {
    counter_call(conn, "SELECT harvest_dead_letter_recount() AS entries").await
}

/// The age in whole seconds of the newest dead letter, or `NULL` with none.
///
/// The plugin status summary sends this on each request. A backward scan of
/// `idx_harvest_dl_failed_at` reads one row (issue #2401).
pub const DLQ_NEWEST_AGE_SQL: &str = concat!(
    "SELECT CEIL(EXTRACT(EPOCH FROM (NOW() - MAX(failed_at))))::BIGINT AS age ",
    "FROM harvest_dead_letters",
);

/// List dead-letter entries, newest first.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure.
pub async fn list_dead_letters(
    conn: &mut AsyncPgConnection,
    limit: i64,
    owner: Option<&str>,
) -> HarvestResult<Vec<DeadLetter>> {
    use crate::schema::harvest_dead_letters::dsl;

    let mut query = dsl::harvest_dead_letters
        .into_boxed()
        .order(dsl::failed_at.desc())
        .limit(limit);

    if let Some(o) = owner {
        query = query.filter(dsl::owner.eq(o.to_string()));
    }

    query
        .select(DeadLetter::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Requeue a dead-letter entry and remove it from the DLQ.
///
/// The replayed task starts fresh in `PENDING` state with the same queue, task
/// type, activity name, workflow execution ID, and input as the dead-letter row.
/// Its `max_attempts` is set to the number of attempts recorded on the original
/// dead-letter entry, with a floor of one.
///
/// # Errors
///
/// - [`HarvestError::NotFound`] if the DLQ entry does not exist.
/// - [`HarvestError::ExecutionNotFound`] if its run is gone.
/// - [`HarvestError::WorkflowNotRunning`] if its run is not running.
/// - [`HarvestError::Config`] if the stored task type is invalid.
/// - [`HarvestError::Database`] if requeue/delete work fails.
pub async fn replay_dead_letter(
    conn: &mut AsyncPgConnection,
    dead_letter_id: Uuid,
    registry: Option<&HandlerRegistry>,
) -> HarvestResult<Uuid> {
    replay_dead_letter_at(conn, dead_letter_id, registry, None).await
}

/// [`replay_dead_letter`] with a `scheduled_at` for the new task (issue #1832).
///
/// `None` makes the task due at once. For a completion-callback entry,
/// `not_before` sets the next delivery attempt instead.
///
/// # Errors
///
/// The same as [`replay_dead_letter`].
pub async fn replay_dead_letter_at(
    conn: &mut AsyncPgConnection,
    dead_letter_id: Uuid,
    registry: Option<&HandlerRegistry>,
    not_before: Option<Timestamp>,
) -> HarvestResult<Uuid> {
    use crate::schema::harvest_dead_letters::dsl;

    // The re-enqueue below writes a `PENDING` task row, so it raises a dispatch
    // hint (issue #1312). The buffering scope holds the hint until this
    // transaction commits. `conn` may already be inside a caller's transaction.
    // The scope does not nest. A nested call therefore leaves its hints with
    // the outermost owner instead of publishing them early.
    crate::dispatch::buffered_settled(Box::pin(conn.transaction::<Uuid, HarvestError, _>(
        async |conn| {
            let entry = dsl::harvest_dead_letters
                .find(dead_letter_id)
                .select(DeadLetter::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?
                .ok_or_else(|| HarvestError::NotFound(format!("dead-letter {dead_letter_id}")))?;

            // A completion-callback dead letter (issue #605) is not a
            // WORKFLOW/ACTIVITY task-queue row. It is an exhausted
            // completion-delivery attempt, and "replay by re-enqueue" below
            // has no meaning for it. Delegate to the delivery's own redrive
            // primitive, not an "invalid task_type" error (issue #921). The
            // generic DLQ "replay" surface (API, bulk replay, UI) must redrive
            // the delivery, not fail.
            if entry.task_type.eq_ignore_ascii_case("callback") {
                return redrive_callback_dead_letter(
                    conn,
                    dead_letter_id,
                    entry.workflow_exec_id,
                    entry.original_task_id,
                    not_before,
                )
                .await;
            }

            let task_type = dead_letter_task_type(dead_letter_id, &entry.task_type)?;

            let codecs = replay_codecs(registry);
            let (mut params, decoded) = requeue_params(entry, task_type, not_before, codecs);

            // Restore required_build_id and concurrency policy from the owning
            // execution so the replayed task is subject to the same constraints.
            if let Some(exec_id) = params.workflow_exec_id {
                use crate::schema::harvest_workflow_executions::dsl as exec_dsl;
                let row: Option<(Option<String>, String, String)> =
                    exec_dsl::harvest_workflow_executions
                        .find(exec_id)
                        .select((
                            harvest_workflow_executions_ext::assigned_build_id,
                            exec_dsl::workflow_name,
                            exec_dsl::state,
                        ))
                        .first(conn)
                        .await
                        .optional()
                        .map_err(crate::error::database_error)?;
                // A dead letter has no foreign key to its run, so the run can
                // be gone. The task row has one. Refuse before the enqueue, as
                // SQLite does, so the caller gets a 404 and not the key text.
                let Some((build_id, workflow_name, state)) = row else {
                    return Err(HarvestError::ExecutionNotFound(
                        crate::types::ExecutionId::from_uuid(exec_id),
                    ));
                };
                // Refuse to revive a task into a workflow that has already
                // reached a terminal state. Re-running the activity/workflow
                // task would execute user code and append events against a
                // dead execution, corrupting its history (issue #367). This
                // is what makes a poison-pill activity DLQ entry — whose
                // owning workflow is failed at quarantine time —
                // non-replayable.
                if state != "RUNNING" {
                    return Err(HarvestError::WorkflowNotRunning(
                        crate::types::ExecutionId::from_uuid(exec_id),
                    ));
                }
                params.required_build_id = build_id;
                // Concurrency policy lives on WorkflowInfo and governs
                // workflow-task slots only. The workflow-level cap does not
                // apply to activity tasks. The claim query enforces caps
                // per task_type, so a mix would throttle activities
                // against the wrong budget.
                if task_type == TaskType::Workflow
                    && decoded
                    && let Some(reg) = registry
                    && let Some(policy) = reg.concurrency_policy(&workflow_name)
                {
                    params.concurrency_key =
                        crate::concurrency::resolve_concurrency_key(policy.key_expr, &params.input);
                    params.max_concurrent = Some(policy.limit);
                }
            }
            restore_activity_concurrency(&mut params, task_type, registry);

            seal_requeued_input(&mut params, decoded, codecs)?;
            let task_id = crate::queue::enqueue(conn, &params).await?;
            let deleted = diesel::delete(dsl::harvest_dead_letters.find(dead_letter_id))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
            if deleted == 0 {
                return Err(HarvestError::NotFound(format!(
                    "dead-letter {dead_letter_id}"
                )));
            }

            Ok(task_id)
        },
    )))
    .await
}

// ---------------------------------------------------------------------------
// Bulk operations
// ---------------------------------------------------------------------------

/// Count dead-letter rows matching `filter` without applying a row limit.
///
/// It populates `BulkDlqResult::matched`. The API fan-out layer also uses it
/// to count matches on shards where the global limit is already exhausted. So
/// `matched` in the aggregated response is the true pre-limit total across all
/// shards.
///
/// This is part of the external-embedder surface (issue #613). The live HTTP
/// path uses the `_api_bulk` variants in the plugin's `api/`. They apply the
/// same predicate set. Keep the two in sync when adding a filter dimension.
///
/// A cause filter is compute-on-read — it loads all SQL-prefiltered rows and
/// classifies each in Rust (symmetric with the aggregate endpoint's accepted
/// cost). `BulkDlqFilter::effective_limit` caps rows *acted on*, not rows
/// *scanned*; narrow with the SQL-expressible filters (queue/activity/workflow/
/// time window/`min_attempts`) on large DLQs.
///
/// Clone-class note: the six-filter chain (`activity_name` through
/// `failed_before`) below repeats verbatim in [`query_dead_letters_for_bulk`].
/// Apply any change to one of those filters to both functions.
///
/// Two instances only, co-changed together each time (issue #613 added
/// `queue_name`/`min_attempts` to both in the same commit).
///
/// `api/dlq_bulk.rs`'s `apply_api_bulk_filters` applies the same predicate set over a
/// richer type. jscpd does not pair it with either copy here. It is not a
/// third textual instance, so the merge-evidence bar (rule of three, or a
/// missed-fix) is not met yet.
///
/// PR #824 attempted this exact extraction. It was closed unmerged with no
/// technical objection on record (stale, not rejected). Re-run jscpd before
/// retrying it, so a new third instance or missed-fix is not missed.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure.
pub async fn count_bulk_filter_matches(
    conn: &mut AsyncPgConnection,
    filter: &BulkDlqFilter,
) -> HarvestResult<i64> {
    use crate::schema::harvest_dead_letters::dsl;
    use diesel::dsl::sql;
    use diesel::sql_types::{Bool, Text};

    let mut query = dsl::harvest_dead_letters.into_boxed();

    if let Some(ref name) = filter.activity_name {
        query = query.filter(dsl::activity_name.eq(name.clone()));
    }
    if let Some(ref wf_name) = filter.workflow_name {
        query = query.filter(
            sql::<Bool>("workflow_exec_id IN (SELECT id FROM harvest_workflow_executions WHERE workflow_name = ")
                .bind::<Text, _>(wf_name.clone())
                .sql(")"),
        );
    }
    if let Some(ref queue) = filter.queue_name {
        query = query.filter(dsl::queue_name.eq(queue.clone()));
    }
    if let Some(min) = filter.min_attempts {
        query = query.filter(dsl::attempts.ge(min));
    }
    if let Some(after) = filter.failed_after {
        query = query.filter(dsl::failed_at.ge(after.to_diesel()));
    }
    if let Some(before) = filter.failed_before {
        query = query.filter(dsl::failed_at.lt(before.to_diesel()));
    }

    // Cause dimensions (issue #613) are compute-on-read: load the SQL-filtered
    // `error` strings and count the ones that pass the cause post-filter.
    if filter.has_cause_filter() {
        let errors: Vec<String> = query
            .select(dsl::error)
            .load(conn)
            .await
            .map_err(crate::error::database_error)?;
        let matched = errors.iter().filter(|e| filter.cause_matches(e)).count();
        return Ok(i64::try_from(matched).unwrap_or(i64::MAX));
    }

    query
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Query dead-letter rows matching `filter`, ordered oldest-first, up to
/// `filter.effective_limit()` rows.
///
/// Clone-class note: the six-filter chain below repeats verbatim in
/// [`count_bulk_filter_matches`]. Apply any change to one of those filters
/// to both functions. Two instances only, so the merge-evidence bar is not
/// met yet. See the note on `count_bulk_filter_matches`.
async fn query_dead_letters_for_bulk(
    conn: &mut AsyncPgConnection,
    filter: &BulkDlqFilter,
) -> HarvestResult<Vec<DeadLetter>> {
    use crate::schema::harvest_dead_letters::dsl;
    use diesel::dsl::sql;
    use diesel::sql_types::{Bool, Text};

    // Cause dimensions (issue #613) are compute-on-read, so the SQL row limit
    // cannot be applied before the post-filter (it would clip pre-filter rows).
    // Drop the SQL limit, order oldest-first, then post-filter and `take` the
    // effective limit — so the cause filter precedes the limit.
    let cause = filter.has_cause_filter();
    let mut query = dsl::harvest_dead_letters
        .into_boxed()
        .order(dsl::failed_at.asc());
    if !cause {
        query = query.limit(filter.effective_limit());
    }

    if let Some(ref name) = filter.activity_name {
        query = query.filter(dsl::activity_name.eq(name.clone()));
    }
    if let Some(ref wf_name) = filter.workflow_name {
        query = query.filter(
            sql::<Bool>("workflow_exec_id IN (SELECT id FROM harvest_workflow_executions WHERE workflow_name = ")
                .bind::<Text, _>(wf_name.clone())
                .sql(")"),
        );
    }
    if let Some(ref queue) = filter.queue_name {
        query = query.filter(dsl::queue_name.eq(queue.clone()));
    }
    if let Some(min) = filter.min_attempts {
        query = query.filter(dsl::attempts.ge(min));
    }
    if let Some(after) = filter.failed_after {
        query = query.filter(dsl::failed_at.ge(after.to_diesel()));
    }
    if let Some(before) = filter.failed_before {
        query = query.filter(dsl::failed_at.lt(before.to_diesel()));
    }

    let rows = query
        .select(DeadLetter::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    if cause {
        let limit = usize::try_from(filter.effective_limit()).unwrap_or(usize::MAX);
        Ok(rows
            .into_iter()
            .filter(|r| filter.cause_matches(&r.error))
            .take(limit)
            .collect())
    } else {
        Ok(rows)
    }
}

/// Bulk replay dead-letter entries matching `filter`.
///
/// Each row is replayed independently through the same path as
/// [`replay_dead_letter`]. A per-row failure does not roll back already-replayed
/// rows. When `filter.dry_run` is `true`, no writes are performed.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the initial filter query fails.
/// Per-row replay errors are captured in [`BulkDlqResult::failures`].
pub async fn bulk_replay_dead_letters(
    conn: &mut AsyncPgConnection,
    filter: &BulkDlqFilter,
    registry: Option<&HandlerRegistry>,
) -> HarvestResult<BulkDlqResult> {
    let matched = usize::try_from(count_bulk_filter_matches(conn, filter).await?).unwrap_or(0);
    let rows = query_dead_letters_for_bulk(conn, filter).await?;
    let preview_ids: Vec<String> = rows.iter().map(|r| r.id.to_string()).collect();

    if filter.dry_run {
        return Ok(BulkDlqResult {
            matched,
            acted_on: 0,
            skipped: 0,
            ids: preview_ids,
            dry_run: true,
            failures: Vec::new(),
        });
    }

    let ids: Vec<Uuid> = rows.iter().map(|r| r.id).collect();
    let mut result = replay_dead_letter_batch(conn, &ids, filter.spread_secs, registry).await?;
    result.matched = matched;
    Ok(result)
}

/// Replay the dead letters `ids`, spread over a window (issue #1832).
///
/// [`redrive_spread_window`] sets the window from `spread_secs`. Each row
/// goes through [`replay_dead_letter_at`] on its own, so a per-row failure
/// does not roll back other rows. A missing row counts as skipped. The
/// result has `matched` at zero. The caller sets it.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the database clock read fails.
/// Per-row errors go into [`BulkDlqResult::failures`].
pub async fn replay_dead_letter_batch(
    conn: &mut AsyncPgConnection,
    ids: &[Uuid],
    spread_secs: Option<u64>,
    registry: Option<&HandlerRegistry>,
) -> HarvestResult<BulkDlqResult> {
    let mut result = BulkDlqResult {
        matched: 0,
        acted_on: 0,
        skipped: 0,
        ids: Vec::with_capacity(ids.len()),
        dry_run: false,
        failures: Vec::new(),
    };
    let schedule = spread_schedule(conn, spread_secs, ids).await?;

    for (&id, not_before) in ids.iter().zip(schedule) {
        match replay_dead_letter_at(conn, id, registry, not_before).await {
            Ok(_task_id) => {
                result.acted_on += 1;
                result.ids.push(id.to_string());
            }
            Err(HarvestError::NotFound(_)) => result.skipped += 1,
            Err(e) => result.failures.push(BulkDlqFailure {
                id: id.to_string(),
                reason: e.to_string(),
            }),
        }
    }

    Ok(result)
}

/// The per-row `scheduled_at` for a bulk redrive of `ids` (issue #1832).
///
/// The base instant is the database clock, not the host clock. Workers
/// compare `scheduled_at` with the database `NOW()` (issue #1807). A zero
/// window reads no clock.
async fn spread_schedule(
    conn: &mut AsyncPgConnection,
    spread_secs: Option<u64>,
    ids: &[Uuid],
) -> HarvestResult<Vec<Option<Timestamp>>> {
    let window = redrive_spread_window(spread_secs, ids.len());
    if window.is_zero() {
        return Ok(vec![None; ids.len()]);
    }
    let now = crate::queue::db_now(conn).await?;
    Ok(redrive_schedule(now, window, ids))
}

/// Delete several dead-letter rows by id in one statement.
///
/// Returns the ids that were actually deleted. An id already gone (raced
/// discard, already replayed) is silently absent from the result, matching
/// the per-row `deleted == 0` skip this replaces rather than erroring.
///
/// `id = ANY($1)` binds the id list as a single array parameter, not one
/// bind per id. So there is no `PostgreSQL` bound-parameter ceiling to chunk
/// against here. Contrast [`crate::audit::insert_audit_batch`], which binds
/// a column per row via a multi-row `VALUES` list.
///
/// An empty slice never sends a statement.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the delete fails. On failure the
/// batch is atomic. No row is deleted where a per-row loop could have
/// deleted an earlier id. It could then hit an error on a later one,
/// leaving a mixed state. See `docs/performance-dlq-bulk-discard.md`'s
/// "Equivalence" section for why this is a disclosed strengthening, not a
/// weakening, of the prior guarantee.
pub async fn discard_dead_letters_batch(
    conn: &mut AsyncPgConnection,
    ids: &[Uuid],
) -> HarvestResult<Vec<Uuid>> {
    use crate::schema::harvest_dead_letters::dsl;

    if ids.is_empty() {
        return Ok(Vec::new());
    }

    diesel::delete(dsl::harvest_dead_letters.filter(dsl::id.eq_any(ids)))
        .returning(dsl::id)
        .get_results(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Bulk discard dead-letter entries matching `filter`.
///
/// All matching rows are deleted from `harvest_dead_letters` in one
/// statement, without re-enqueueing. When `filter.dry_run` is `true`, no
/// deletes are performed.
///
/// A failure of the batched delete itself (statement timeout, lock
/// contention) is **not** returned as an `Err`. It is captured into the
/// returned [`BulkDlqResult::failures`] instead, one [`BulkDlqFailure`] per
/// selected id, with `acted_on` left at `0`.
///
/// Callers that only check the outer `Result` — including a bare `?` — will
/// treat this as success. Inspect `failures` to detect it, exactly as
/// callers of [`bulk_replay_dead_letters`] already must.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the initial filter query (row
/// selection or the `matched` count) fails, before any delete is
/// attempted.
pub async fn bulk_discard_dead_letters(
    conn: &mut AsyncPgConnection,
    filter: &BulkDlqFilter,
) -> HarvestResult<BulkDlqResult> {
    let matched = usize::try_from(count_bulk_filter_matches(conn, filter).await?).unwrap_or(0);
    let rows = query_dead_letters_for_bulk(conn, filter).await?;
    let ids: Vec<Uuid> = rows.iter().map(|r| r.id).collect();
    let preview_ids: Vec<String> = ids.iter().map(ToString::to_string).collect();

    if filter.dry_run {
        return Ok(BulkDlqResult {
            matched,
            acted_on: 0,
            skipped: 0,
            ids: preview_ids,
            dry_run: true,
            failures: Vec::new(),
        });
    }

    // A batch failure is captured into `failures` for every selected id,
    // rather than propagated. This matches the API layer's
    // `bulk_discard_dead_letters_for_selector`, kept in sync per this
    // module's own convention -- see that function's doc comment for why.
    match discard_dead_letters_batch(conn, &ids).await {
        Ok(deleted_ids) => {
            let deleted: std::collections::HashSet<Uuid> = deleted_ids.into_iter().collect();
            let acted_ids: Vec<String> = ids
                .iter()
                .filter(|id| deleted.contains(id))
                .map(ToString::to_string)
                .collect();
            let acted_on = acted_ids.len();
            let skipped = ids.len() - acted_on;
            Ok(BulkDlqResult {
                matched,
                acted_on,
                skipped,
                ids: acted_ids,
                dry_run: false,
                failures: Vec::new(),
            })
        }
        Err(e) => {
            let reason = e.to_string();
            Ok(BulkDlqResult {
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
            })
        }
    }
}

// ---------------------------------------------------------------------------
// Redrive operations (issue #510)
// ---------------------------------------------------------------------------

/// Apply the redrive filter dimensions to a boxed `harvest_dead_letters` query.
///
/// Shared by [`count_redrive_filter_matches`] and
/// [`query_dead_letters_for_redrive`] so the count and the acted-on set always
/// see identical predicates.
fn apply_redrive_filter<'a>(
    mut query: crate::schema::harvest_dead_letters::BoxedQuery<'a, diesel::pg::Pg>,
    filter: &RedriveFilter,
) -> crate::schema::harvest_dead_letters::BoxedQuery<'a, diesel::pg::Pg> {
    use crate::schema::harvest_dead_letters::dsl;
    use diesel::PgTextExpressionMethods;

    if let Some(ref queue) = filter.queue {
        query = query.filter(dsl::queue_name.eq(queue.clone()));
    }
    if let Some(ref wf_name) = filter.workflow_name {
        use crate::schema::harvest_workflow_executions::dsl as exec_dsl;
        use diesel::NullableExpressionMethods;
        query = query.filter(
            dsl::workflow_exec_id.eq_any(
                exec_dsl::harvest_workflow_executions
                    .filter(exec_dsl::workflow_name.eq(wf_name.clone()))
                    .select(exec_dsl::id.nullable()),
            ),
        );
    }
    if let Some(after) = filter.dead_lettered_after {
        query = query.filter(dsl::failed_at.ge(after.to_diesel()));
    }
    if let Some(before) = filter.dead_lettered_before {
        query = query.filter(dsl::failed_at.lt(before.to_diesel()));
    }
    if let Some(ref needle) = filter.error_contains {
        query = query.filter(dsl::error.ilike(format!("%{}%", escape_like(needle))));
    }
    if let Some(ref ids) = filter.dead_letter_ids {
        query = query.filter(dsl::id.eq_any(ids.clone()));
    }
    query
}

/// Count dead-letter rows matching `filter` without applying a row cap.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure.
pub async fn count_redrive_filter_matches(
    conn: &mut AsyncPgConnection,
    filter: &RedriveFilter,
) -> HarvestResult<i64> {
    use crate::schema::harvest_dead_letters::dsl;

    apply_redrive_filter(dsl::harvest_dead_letters.into_boxed(), filter)
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Query dead-letter rows matching `filter`, oldest-first, up to
/// `filter.effective_max()` rows.
async fn query_dead_letters_for_redrive(
    conn: &mut AsyncPgConnection,
    filter: &RedriveFilter,
) -> HarvestResult<Vec<DeadLetter>> {
    use crate::schema::harvest_dead_letters::dsl;

    let query = dsl::harvest_dead_letters
        .into_boxed()
        .order(dsl::failed_at.asc())
        .limit(filter.effective_max());

    apply_redrive_filter(query, filter)
        .select(DeadLetter::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Redrive a single dead-letter entry (issue #510).
///
/// Re-enqueues the dead-lettered task onto its original queue with a fresh
/// retry budget. Unlike [`replay_dead_letter`], a redrive **reactivates** an
/// owning execution sealed `FAILED` at quarantine time (`FAILED → RUNNING`).
/// It appends a [`WorkflowEvent::WorkflowRedriven`] event, so replay resumes
/// from existing history append-only. The whole operation is one
/// transaction.
///
/// The quarantine closed each open task row of the run. The redrive opens
/// the rows that the run still waits for: its workflow task and each pending
/// sibling activity (issue #3095).
///
/// Outcomes:
/// - Missing DLQ row → `Ok(Skipped)` (idempotent: a second redrive of the same
///   id is a no-op, since the row is deleted on the first redrive).
/// - Owning execution `RUNNING` → `Ok(Skipped)` and the row is deleted (the
///   live execution already owns the work; re-enqueuing would double-dispatch).
/// - Owning execution `FAILED` → reactivate + re-enqueue → `Ok(Redriven(task))`.
/// - Owning execution any other terminal state (`COMPLETED`/`CANCELLED`/…) →
///   `Err` with a clear message; the row is left in place for the operator.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the owning execution is in a
/// non-`FAILED` terminal state, or [`HarvestError::Database`] on query failure.
pub async fn redrive_dead_letter(
    conn: &mut AsyncPgConnection,
    dead_letter_id: Uuid,
    registry: Option<&HandlerRegistry>,
    reason: Option<&str>,
) -> HarvestResult<RedriveOutcome> {
    redrive_dead_letter_at(conn, dead_letter_id, registry, reason, None).await
}

/// The dead letter of a redrive, as its plan reads it.
struct RedrivenLetter {
    /// The id of the task that failed.
    original_task_id: Uuid,
    /// The error text of the dead letter.
    error: String,
}

/// Reopen the `FAILED` run `exec_id`, and open its closed task rows again
/// (issue #3095).
///
/// `params` is the new row of `letter`. The other rows get the same slot. A
/// workflow dead letter enqueues its own workflow task, so only an activity
/// one opens the closed workflow row.
///
/// The worker finds the activity of a row with no id by its name, and that
/// name can fit another pending activity. Only then the new row gets the id
/// that the original row records. The result is then the count of the
/// earlier starts that the new row must carry. In each other case it is 0.
async fn reopen_run(
    conn: &mut AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    (dead_letter_id, letter): (Uuid, &RedrivenLetter),
    reason: Option<&str>,
    not_before: Option<Timestamp>,
    params: &mut EnqueueParams,
) -> HarvestResult<i32> {
    // Undecoded: the plan reads ids, names and error text only.
    let history = crate::store::load_history_undecoded(conn, exec_id)
        .await?
        .events;
    let closed = crate::queue::closed_activity_tasks(conn, exec_id).await?;
    let is_activity = params.task_type == TaskType::Activity;
    let name = params.activity_name.clone().unwrap_or_default();
    let plan = redrive_plan(
        &history,
        is_activity.then_some((letter.original_task_id, name.as_str())),
        &closed,
    );
    // The window must start after the slot on both clocks.
    let slot = deadline_slot(conn, not_before).await?;
    crate::execution::reopen_failed_execution(
        conn,
        exec_id,
        dead_letter_id,
        reason,
        slot,
        is_activity_quarantine(&history, &plan, &letter.error),
    )
    .await?;
    crate::queue::reopen_closed_tasks(
        conn,
        exec_id,
        &plan.siblings,
        is_activity,
        params.scheduled_at,
    )
    .await?;
    let Some(id) = plan.recorded else {
        return Ok(0);
    };
    if replayed_activity(&history, &name) == ReplayedActivity::Pending(id) {
        return Ok(0);
    }
    params.activity_id = Some(id.as_uuid());
    let starts = history
        .iter()
        .filter(|event| {
            matches!(event, WorkflowEvent::ActivityStarted { activity_id, .. } if *activity_id == id)
        })
        .count();
    Ok(i32::try_from(starts).unwrap_or(i32::MAX))
}

/// [`redrive_dead_letter`] with a `scheduled_at` for the new task (issue #1832).
///
/// `None` makes the task due at once. For a completion-callback entry,
/// `not_before` sets the next delivery attempt instead.
///
/// # Errors
///
/// The same as [`redrive_dead_letter`].
// The issue #1979 decode flag puts this one line over the limit. The redrive
// is one transaction's worth of steps, and splitting it would hide their order.
#[allow(clippy::too_many_lines)]
pub async fn redrive_dead_letter_at(
    conn: &mut AsyncPgConnection,
    dead_letter_id: Uuid,
    registry: Option<&HandlerRegistry>,
    reason: Option<&str>,
    not_before: Option<Timestamp>,
) -> HarvestResult<RedriveOutcome> {
    use crate::schema::harvest_dead_letters::dsl;

    // Same buffering scope as `replay_dead_letter`: the re-enqueue raises a
    // dispatch hint, and the hint waits for the commit (issue #1312).
    crate::dispatch::buffered_settled(Box::pin(
        conn.transaction::<RedriveOutcome, HarvestError, _>(async |conn| {
            let Some(entry) = dsl::harvest_dead_letters
                .find(dead_letter_id)
                .select(DeadLetter::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?
            else {
                // Already redriven (or discarded): idempotent no-op.
                return Ok(RedriveOutcome::Skipped);
            };

            // Delegate a completion-callback dead letter (issue #605) to its
            // own redrive primitive, not an "invalid task_type" error (issue
            // #921). See the doc comment of `redrive_callback_dead_letter`.
            if entry.task_type.eq_ignore_ascii_case("callback") {
                return match redrive_callback_dead_letter(
                    conn,
                    dead_letter_id,
                    entry.workflow_exec_id,
                    entry.original_task_id,
                    not_before,
                )
                .await
                {
                    Ok(delivery_id) => Ok(RedriveOutcome::Redriven(delivery_id)),
                    Err(HarvestError::NotFound(_)) => Ok(RedriveOutcome::Skipped),
                    Err(e) => Err(e),
                };
            }

            let task_type = dead_letter_task_type(dead_letter_id, &entry.task_type)?;

            let letter = RedrivenLetter {
                original_task_id: entry.original_task_id,
                error: entry.error.clone(),
            };
            let codecs = replay_codecs(registry);
            let (mut params, decoded) = requeue_params(entry, task_type, not_before, codecs);

            let mut starts = 0;
            if let Some(exec_uuid) = params.workflow_exec_id {
                use crate::schema::harvest_workflow_executions::dsl as exec_dsl;
                let row: Option<(Option<String>, String, String)> =
                    exec_dsl::harvest_workflow_executions
                        .find(exec_uuid)
                        .select((
                            harvest_workflow_executions_ext::assigned_build_id,
                            exec_dsl::workflow_name,
                            exec_dsl::state,
                        ))
                        .for_update()
                        .first(conn)
                        .await
                        .optional()
                        .map_err(crate::error::database_error)?;

                let (build_id, workflow_name, state) = row.ok_or_else(|| {
                    HarvestError::NotFound(format!("workflow execution {exec_uuid}"))
                })?;

                match state.as_str() {
                    // Live execution already owns the work — converge state by
                    // deleting the stale DLQ row and report a skip rather than
                    // double-dispatching a second task.
                    "RUNNING" | "PAUSED" => {
                        diesel::delete(dsl::harvest_dead_letters.find(dead_letter_id))
                            .execute(conn)
                            .await
                            .map_err(crate::error::database_error)?;
                        return Ok(RedriveOutcome::Skipped);
                    }
                    // The load-bearing differentiator (AC #7): reopen a run
                    // sealed FAILED at quarantine time so it can resume.
                    "FAILED" => {
                        let exec_id = crate::types::ExecutionId::from_uuid(exec_uuid);
                        starts = reopen_run(
                            conn,
                            exec_id,
                            (dead_letter_id, &letter),
                            reason,
                            not_before,
                            &mut params,
                        )
                        .await?;
                    }
                    // Non-FAILED terminal states are not resurrectable.
                    other => {
                        return Err(HarvestError::Config(format!(
                            "cannot redrive dead-letter {dead_letter_id}: owning execution \
                         {exec_uuid} is {other} (terminal, not resurrectable)"
                        )));
                    }
                }

                params.required_build_id = build_id;
                if task_type == TaskType::Workflow
                    && decoded
                    && let Some(reg) = registry
                    && let Some(policy) = reg.concurrency_policy(&workflow_name)
                {
                    params.concurrency_key =
                        crate::concurrency::resolve_concurrency_key(policy.key_expr, &params.input);
                    params.max_concurrent = Some(policy.limit);
                }
            }
            restore_activity_concurrency(&mut params, task_type, registry);

            seal_requeued_input(&mut params, decoded, codecs)?;
            let task_id = crate::queue::enqueue(conn, &params).await?;
            if starts > 0 {
                crate::queue::carry_starts(conn, task_id, starts).await?;
            }
            diesel::delete(dsl::harvest_dead_letters.find(dead_letter_id))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;

            Ok(RedriveOutcome::Redriven(task_id))
        }),
    ))
    .await
}

/// Redrive all dead-letter entries matching `filter` (issue #510).
///
/// Each row is redriven independently through [`redrive_dead_letter`] so a
/// per-row rejection never rolls back already-redriven rows. When
/// `filter.dry_run` is `true`, no writes are performed and `ids` carries the
/// bounded sample that would be redriven. One `harvest.dlq.redriven{queue,
/// outcome}` counter increment is emitted per non-dry-run row.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the initial filter query fails.
/// Per-row rejections are captured in [`RedriveResult::failures`].
pub async fn redrive_dead_letters(
    conn: &mut AsyncPgConnection,
    filter: &RedriveFilter,
    registry: Option<&HandlerRegistry>,
    reason: Option<&str>,
    metrics: &dyn crate::telemetry::MetricsRecorder,
) -> HarvestResult<RedriveResult> {
    let matched = usize::try_from(count_redrive_filter_matches(conn, filter).await?).unwrap_or(0);
    let rows = query_dead_letters_for_redrive(conn, filter).await?;

    if filter.dry_run {
        return Ok(RedriveResult {
            matched,
            redriven: 0,
            skipped: 0,
            failed: 0,
            ids: rows.iter().map(|r| r.id.to_string()).collect(),
            dry_run: true,
            failures: Vec::new(),
        });
    }

    let mut redriven = 0usize;
    let mut skipped = 0usize;
    let mut ids: Vec<String> = Vec::with_capacity(rows.len());
    let mut failures: Vec<BulkDlqFailure> = Vec::new();
    let row_ids: Vec<Uuid> = rows.iter().map(|r| r.id).collect();
    let schedule = spread_schedule(conn, filter.spread_secs, &row_ids).await?;

    for (row, not_before) in rows.iter().zip(schedule) {
        match redrive_dead_letter_at(conn, row.id, registry, reason, not_before).await {
            Ok(RedriveOutcome::Redriven(_task_id)) => {
                redriven += 1;
                ids.push(row.id.to_string());
                metrics.record_dlq_redriven(&row.queue_name, "redriven");
            }
            Ok(RedriveOutcome::Skipped) => {
                skipped += 1;
                metrics.record_dlq_redriven(&row.queue_name, "skipped");
            }
            Err(e) => {
                failures.push(BulkDlqFailure {
                    id: row.id.to_string(),
                    reason: e.to_string(),
                });
                metrics.record_dlq_redriven(&row.queue_name, "failed");
            }
        }
    }

    Ok(RedriveResult {
        matched,
        redriven,
        skipped,
        failed: failures.len(),
        ids,
        dry_run: false,
        failures,
    })
}

/// Compute a per-shard DLQ aggregate against the connection's own database.
///
/// Loads the filtered dead-letter rows and groups them in process so the derived
/// [`failure_signature`] (which has no stored column) can be computed on read.
/// The returned [`DlqAggregatePartial`] is shard-local; callers fan out across
/// shards with `iter_shards()` and combine the partials with
/// [`merge_dlq_aggregates`].
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure.
pub async fn aggregate_dead_letters(
    conn: &mut AsyncPgConnection,
    params: &DlqAggregateParams,
) -> HarvestResult<DlqAggregatePartial> {
    use crate::schema::harvest_dead_letters::dsl;
    use diesel::dsl::sql;
    use diesel::sql_types::{Bool, Text};

    let total: i64 = dsl::harvest_dead_letters
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;

    let mut query = dsl::harvest_dead_letters.into_boxed();
    if let Some(ref name) = params.activity_name {
        query = query.filter(dsl::activity_name.eq(name.clone()));
    }
    if let Some(ref q) = params.queue_name {
        query = query.filter(dsl::queue_name.eq(q.clone()));
    }
    if let Some(ref tt) = params.task_type {
        query = query.filter(
            sql::<Bool>("LOWER(task_type) = LOWER(")
                .bind::<Text, _>(tt.clone())
                .sql(")"),
        );
    }
    if let Some(since) = params.since {
        query = query.filter(dsl::failed_at.ge(since.to_diesel()));
    }
    if let Some(until) = params.until {
        query = query.filter(dsl::failed_at.lt(until.to_diesel()));
    }
    if let Some(min) = params.min_attempts {
        query = query.filter(dsl::attempts.ge(min));
    }
    if let Some(ref wf_name) = params.workflow_name {
        query = query.filter(
            sql::<Bool>(
                "workflow_exec_id IN (SELECT id FROM harvest_workflow_executions WHERE workflow_name = ",
            )
            .bind::<Text, _>(wf_name.clone())
            .sql(")"),
        );
    }

    let rows: Vec<AggregateRow> = query
        .select((
            dsl::id,
            dsl::workflow_exec_id,
            dsl::activity_name,
            dsl::queue_name,
            dsl::task_type,
            dsl::failed_at,
            dsl::error,
        ))
        .load::<(
            Uuid,
            Option<Uuid>,
            Option<String>,
            String,
            String,
            crate::time::sql::SqlTimestamp,
            String,
        )>(conn)
        .await
        .map_err(crate::error::database_error)?
        .into_iter()
        .map(
            |(id, exec_id, activity, queue, task_type, failed_at, error)| {
                (
                    id,
                    exec_id,
                    activity,
                    queue,
                    task_type,
                    failed_at.to_jiff(),
                    error,
                )
            },
        )
        .collect();

    let filtered_total = i64::try_from(rows.len()).unwrap_or(i64::MAX);

    // Resolve workflow names only when grouping on that dimension.
    let workflow_names = if params.group_by.contains(&DlqGroupDimension::WorkflowName) {
        let exec_ids: Vec<Uuid> = rows.iter().filter_map(|r| r.1).collect();
        load_workflow_names(conn, &exec_ids).await?
    } else {
        HashMap::new()
    };

    let groups = group_dead_letter_rows(rows, params, &workflow_names);

    Ok(DlqAggregatePartial {
        total,
        filtered_total,
        groups: groups.into_values().collect(),
    })
}

async fn load_workflow_names(
    conn: &mut AsyncPgConnection,
    exec_ids: &[Uuid],
) -> HarvestResult<HashMap<Uuid, String>> {
    use crate::schema::harvest_workflow_executions::dsl as wf;

    if exec_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(Uuid, String)> = wf::harvest_workflow_executions
        .filter(wf::id.eq_any(exec_ids))
        .select((wf::id, wf::workflow_name))
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(rows.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `chrono` held a far-future sentinel and read more than 9 fraction
    /// digits. Both still parse.
    #[test]
    fn parse_instant_reads_what_chrono_read() {
        let now = Timestamp::constant(1_700_000_000, 0);
        assert_eq!(
            parse_instant("until", "9999-12-31T23:59:59Z", now),
            Ok(Timestamp::MAX)
        );
        assert_eq!(
            parse_instant("since", "2026-01-01T00:00:00.1234567891Z", now),
            Ok(Timestamp::constant(1_767_225_600, 123_456_789))
        );
        assert!(parse_instant("since", "soon", now).is_err());
    }

    fn aead_codecs() -> PayloadCodecs {
        let codecs = PayloadCodecs::default();
        let key = crate::aead_codec::DataKey::from_bytes(&[0x11; 32]).expect("key");
        crate::aead_codec::AeadCodec::new("k1", &key)
            .expect("codec")
            .register_with(&codecs)
            .expect("register");
        codecs.set_column_encoding(true);
        codecs
    }

    /// A task row stores its input as an envelope (issue #2043). The dead
    /// letter takes that stored form and keeps one envelope layer. A clear
    /// input gets one layer too.
    #[test]
    fn a_stored_input_keeps_one_envelope_layer() {
        let codecs = aead_codecs();
        let plain = serde_json::json!({"ssn": "123-45-6789"});
        let stored = codecs.encode_column(&plain).expect("encode");
        for input in [&stored, &plain] {
            let kept = dead_letter_input(&codecs, input).expect("input");
            assert!(crate::payload_codec::is_codec_envelope(&kept), "{kept}");
            assert_eq!(
                codecs.decode_column(&kept).expect("decode"),
                plain,
                "the input must decode once to the plaintext"
            );
        }
    }

    /// An input that this registry cannot decode is already ciphertext. A
    /// quarantine keeps it and does not fail.
    #[test]
    fn an_undecodable_stored_input_is_kept_as_it_is() {
        let writer = aead_codecs();
        let stored = writer
            .encode_column(&serde_json::json!({"ssn": "123-45-6789"}))
            .expect("encode");
        let reader = PayloadCodecs::default();
        let kept = dead_letter_input(&reader, &stored).expect("input");
        assert_eq!(kept, stored);
    }

    fn dead_letter_with_quota_key(quota_key: Option<&str>) -> DeadLetter {
        DeadLetter {
            id: Uuid::nil(),
            original_task_id: Uuid::nil(),
            queue_name: "q".into(),
            task_type: "workflow".into(),
            workflow_exec_id: None,
            activity_name: None,
            input: serde_json::json!({}),
            error: String::new(),
            attempts: 1,
            failed_at: Timestamp::now(),
            owner: None,
            severity: None,
            workflow_name: None,
            quota_key: quota_key.map(str::to_owned),
        }
    }

    /// A redrive takes a valid quota key as its fairness key. An invalid
    /// quota key gives the default key, which the weight API can address
    /// (issue #1976).
    #[test]
    fn redrive_uses_only_a_valid_quota_key_as_its_fairness_key() {
        let codecs = PayloadCodecs::default();
        let key_of = |quota_key: Option<&str>| {
            let (params, _) = requeue_params(
                dead_letter_with_quota_key(quota_key),
                TaskType::Workflow,
                None,
                &codecs,
            );
            params.fairness_key
        };
        assert_eq!(key_of(Some("tenant-a")).as_deref(), Some("tenant-a"));
        for bad in ["", " x", "..", "a\u{7}b"] {
            assert_eq!(key_of(Some(bad)), None, "quota key {bad:?}");
        }
        assert_eq!(key_of(None), None);
    }

    // ── Redrive filter unit tests (issue #510) ───────────────────────────────

    #[test]
    fn redrive_filter_is_empty_only_when_no_substantive_criterion() {
        assert!(RedriveFilter::default().is_empty());
        // max / dry_run alone do not count.
        assert!(
            RedriveFilter {
                max: Some(10),
                dry_run: true,
                ..Default::default()
            }
            .is_empty()
        );
        // Each substantive field alone is non-empty.
        assert!(
            !RedriveFilter {
                queue: Some("q".into()),
                ..Default::default()
            }
            .is_empty()
        );
        assert!(
            !RedriveFilter {
                workflow_name: Some("wf".into()),
                ..Default::default()
            }
            .is_empty()
        );
        assert!(
            !RedriveFilter {
                error_contains: Some("timeout".into()),
                ..Default::default()
            }
            .is_empty()
        );
        assert!(
            !RedriveFilter {
                dead_lettered_after: Some(Timestamp::now()),
                ..Default::default()
            }
            .is_empty()
        );
        assert!(
            !RedriveFilter {
                dead_letter_ids: Some(vec![Uuid::new_v4()]),
                ..Default::default()
            }
            .is_empty()
        );
        // An empty id vector is not a substantive criterion.
        assert!(
            RedriveFilter {
                dead_letter_ids: Some(vec![]),
                ..Default::default()
            }
            .is_empty()
        );
    }

    #[test]
    fn redrive_filter_effective_max_clamps() {
        assert_eq!(RedriveFilter::default().effective_max(), 100);
        assert_eq!(
            RedriveFilter {
                max: Some(0),
                ..Default::default()
            }
            .effective_max(),
            1,
            "zero must clamp to 1, never a silent LIMIT 0"
        );
        assert_eq!(
            RedriveFilter {
                max: Some(50_000),
                ..Default::default()
            }
            .effective_max(),
            i64::from(MAX_BULK_LIMIT)
        );
        assert_eq!(
            RedriveFilter {
                max: Some(250),
                ..Default::default()
            }
            .effective_max(),
            250
        );
    }

    #[test]
    fn escape_like_escapes_wildcards() {
        assert_eq!(escape_like("plain"), "plain");
        assert_eq!(escape_like("50%"), "50\\%");
        assert_eq!(escape_like("a_b"), "a\\_b");
        assert_eq!(escape_like("path\\x"), "path\\\\x");
        assert_eq!(escape_like("%_\\"), "\\%\\_\\\\");
    }

    #[test]
    fn redrive_outcome_is_copy_eq() {
        let id = Uuid::new_v4();
        assert_eq!(RedriveOutcome::Redriven(id), RedriveOutcome::Redriven(id));
        assert_ne!(RedriveOutcome::Redriven(id), RedriveOutcome::Skipped);
    }

    #[test]
    fn dead_letter_entry_builds() {
        let entry = NewDeadLetterEntry {
            original_task_id: Uuid::new_v4(),
            queue_name: "email-queue".into(),
            task_type: "ACTIVITY".into(),
            workflow_exec_id: Some(Uuid::new_v4()),
            activity_name: Some("send_email".into()),
            input: serde_json::json!({"to": "alice@example.com"}),
            error: "SMTP connection refused after 3 attempts".into(),
            attempts: 3,
            owner: None,
            severity: None,
        };

        assert_eq!(entry.queue_name, "email-queue");
        assert_eq!(entry.task_type, "ACTIVITY");
        assert_eq!(entry.attempts, 3);
        assert!(entry.activity_name.is_some());
        assert!(entry.workflow_exec_id.is_some());
        assert!(entry.error.contains("SMTP"));
    }

    #[test]
    fn dead_letter_entry_without_optional_fields() {
        let entry = NewDeadLetterEntry {
            original_task_id: Uuid::new_v4(),
            queue_name: "default".into(),
            task_type: "WORKFLOW".into(),
            workflow_exec_id: None,
            activity_name: None,
            input: serde_json::Value::Null,
            error: "unknown failure".into(),
            attempts: 1,
            owner: None,
            severity: None,
        };

        assert!(entry.workflow_exec_id.is_none());
        assert!(entry.activity_name.is_none());
        assert_eq!(entry.attempts, 1);
    }

    #[test]
    fn invalid_dead_letter_task_type_is_config_error() {
        let dead_letter_id = Uuid::new_v4();
        let error = dead_letter_task_type(dead_letter_id, "timer").unwrap_err();

        assert!(
            matches!(error, HarvestError::Config(message) if message.contains("invalid task_type"))
        );
    }

    #[test]
    fn dead_letter_reason_history_cap_is_typed_json() {
        let reason = DeadLetterReason::HistoryCapExceeded {
            count: 12_001,
            cap: 12_000,
            workflow_type: "billing_poll".into(),
        };

        let json = reason.to_string();
        let back: DeadLetterReason =
            serde_json::from_str(&json).expect("typed reason should deserialize");

        assert_eq!(back, reason);
        assert!(json.contains("HistoryCapExceeded"));
    }

    #[test]
    fn dead_letter_reason_history_bytes_cap_is_typed_json() {
        // Issue #1804: the byte cap has its own typed reason.
        let reason = DeadLetterReason::HistoryBytesCapExceeded {
            bytes: 52_428_801,
            cap: 52_428_800,
            workflow_type: "billing_poll".into(),
        };

        let json = reason.to_string();
        let back: DeadLetterReason =
            serde_json::from_str(&json).expect("typed reason should deserialize");

        assert_eq!(back, reason);
        assert_eq!(dlq_reason(&json), "history_bytes_cap_exceeded");
        assert_eq!(error_class(&json), "HistoryBytesCapExceeded");
    }

    #[test]
    fn history_cap_reasons_keep_the_bytes_the_sqlite_backend_mirrors() {
        // Issue #2023: `autumn_harvest_sqlite::HistoryCapReason` writes these
        // exact bytes. Its own test pins the same literals.
        let events = DeadLetterReason::HistoryCapExceeded {
            count: 12_001,
            cap: 12_000,
            workflow_type: "billing_poll".into(),
        };
        let bytes = DeadLetterReason::HistoryBytesCapExceeded {
            bytes: 52_428_801,
            cap: 52_428_800,
            workflow_type: "billing_poll".into(),
        };

        assert_eq!(
            events.to_string(),
            r#"{"type":"HistoryCapExceeded","count":12001,"cap":12000,"workflow_type":"billing_poll"}"#
        );
        assert_eq!(
            bytes.to_string(),
            r#"{"type":"HistoryBytesCapExceeded","bytes":52428801,"cap":52428800,"workflow_type":"billing_poll"}"#
        );
    }

    #[test]
    fn dead_letter_reason_poison_pill_is_typed_json() {
        let reason = DeadLetterReason::PoisonPill {
            crash_strikes: 3,
            last_worker_id: Some("worker-7".into()),
        };

        let json = reason.to_string();
        let back: DeadLetterReason =
            serde_json::from_str(&json).expect("typed reason should deserialize");

        assert_eq!(back, reason);
        // Carries the discriminator distinguishing it from clean retry exhaustion,
        // plus the crash-strike count and last worker for triage (issue #367 AC5).
        assert!(json.contains("PoisonPill"));
        assert!(json.contains("crash_strikes"));
        assert!(json.contains("worker-7"));
    }

    #[test]
    fn dead_letter_reason_workflow_task_timeout_is_typed_json() {
        let reason = DeadLetterReason::WorkflowTaskTimeout {
            task_timeout_strikes: 3,
            timeout_secs: 10,
        };

        let json = reason.to_string();
        let back: DeadLetterReason =
            serde_json::from_str(&json).expect("typed reason should deserialize");

        assert_eq!(back, reason);
        assert!(json.contains("WorkflowTaskTimeout"));
        assert!(json.contains("task_timeout_strikes"));
        assert!(json.contains("timeout_secs"));
    }

    #[test]
    fn dead_letter_reason_callback_delivery_exhausted_is_typed_json() {
        let delivery_id = Uuid::new_v4();
        let reason = DeadLetterReason::CallbackDeliveryExhausted {
            delivery_id,
            attempts: 5,
            last_status: Some(503),
            target: "https://api.example.com/hook".into(),
        };

        let json = reason.to_string();
        let back: DeadLetterReason =
            serde_json::from_str(&json).expect("typed reason should deserialize");

        assert_eq!(back, reason);
        assert!(json.contains("CallbackDeliveryExhausted"));
        assert!(json.contains("api.example.com"));
        assert!(json.contains("503"));
    }

    #[test]
    fn callback_delivery_exhausted_is_distinct_from_poison_pill_and_timeout() {
        // A delivery DLQ entry must never be mistaken for clean task-retry
        // exhaustion (issue #605 AC: "typed reason distinct from clean
        // task-retry exhaustion").
        let callback = DeadLetterReason::CallbackDeliveryExhausted {
            delivery_id: Uuid::new_v4(),
            attempts: 5,
            last_status: None,
            target: "https://api.example.com/hook".into(),
        };
        let poison_pill = DeadLetterReason::PoisonPill {
            crash_strikes: 3,
            last_worker_id: None,
        };
        assert_ne!(callback.to_string(), poison_pill.to_string());
        assert!(!matches!(callback, DeadLetterReason::PoisonPill { .. }));
        assert!(!matches!(
            callback,
            DeadLetterReason::WorkflowTaskTimeout { .. }
        ));
    }

    #[test]
    fn bulk_filter_is_empty_when_no_criteria_set() {
        let filter = BulkDlqFilter::default();
        assert!(filter.is_empty());
    }

    #[test]
    fn bulk_filter_is_not_empty_when_activity_name_set() {
        let filter = BulkDlqFilter {
            activity_name: Some("send_email".into()),
            ..BulkDlqFilter::default()
        };
        assert!(!filter.is_empty());
    }

    #[test]
    fn bulk_filter_is_not_empty_when_workflow_name_set() {
        let filter = BulkDlqFilter {
            workflow_name: Some("onboarding".into()),
            ..BulkDlqFilter::default()
        };
        assert!(!filter.is_empty());
    }

    #[test]
    fn bulk_filter_is_not_empty_when_failed_after_set() {
        let filter = BulkDlqFilter {
            failed_after: Some(jiff::Timestamp::now()),
            ..BulkDlqFilter::default()
        };
        assert!(!filter.is_empty());
    }

    #[test]
    fn bulk_dlq_filter_is_empty_false_for_queue_only() {
        let filter = BulkDlqFilter {
            queue_name: Some("low-pri".into()),
            ..BulkDlqFilter::default()
        };
        assert!(!filter.is_empty());
    }

    #[test]
    fn bulk_dlq_filter_is_empty_false_for_min_attempts_only() {
        let filter = BulkDlqFilter {
            min_attempts: Some(3),
            ..BulkDlqFilter::default()
        };
        assert!(!filter.is_empty());
    }

    #[test]
    fn bulk_filter_is_not_empty_when_failed_before_set() {
        let filter = BulkDlqFilter {
            failed_before: Some(jiff::Timestamp::now()),
            ..BulkDlqFilter::default()
        };
        assert!(!filter.is_empty());
    }

    #[test]
    fn bulk_filter_effective_limit_defaults_to_100() {
        let filter = BulkDlqFilter::default();
        assert_eq!(filter.effective_limit(), 100);
    }

    #[test]
    fn bulk_filter_effective_limit_uses_provided_value() {
        let filter = BulkDlqFilter {
            limit: Some(250),
            ..BulkDlqFilter::default()
        };
        assert_eq!(filter.effective_limit(), 250);
    }

    #[test]
    fn bulk_filter_effective_limit_floors_at_1_for_zero() {
        let filter = BulkDlqFilter {
            limit: Some(0),
            ..BulkDlqFilter::default()
        };
        assert_eq!(filter.effective_limit(), 1);
    }

    // ── Redrive spread (issue #1832) ─────────────────────────────────────

    use std::time::Duration as StdDuration;

    #[test]
    fn spread_window_honours_an_explicit_value() {
        assert_eq!(
            redrive_spread_window(Some(60), 1000),
            StdDuration::from_secs(60)
        );
        assert_eq!(
            redrive_spread_window(Some(60), 1),
            StdDuration::from_secs(60)
        );
        assert_eq!(redrive_spread_window(Some(0), 1000), StdDuration::ZERO);
    }

    #[test]
    fn spread_window_caps_an_explicit_value() {
        assert_eq!(
            redrive_spread_window(Some(u64::MAX), 10),
            StdDuration::from_secs(MAX_REDRIVE_SPREAD_SECS)
        );
    }

    #[test]
    fn spread_window_default_is_pro_rated_by_batch_size() {
        assert_eq!(redrive_spread_window(None, 1000), DEFAULT_REDRIVE_SPREAD);
        assert_eq!(redrive_spread_window(None, 100), StdDuration::from_secs(6));
        assert_eq!(redrive_spread_window(None, 1), StdDuration::from_millis(60));
        assert_eq!(redrive_spread_window(None, 0), StdDuration::ZERO);
        // More rows than the bulk cap never exceed the default window.
        assert_eq!(redrive_spread_window(None, 5000), DEFAULT_REDRIVE_SPREAD);
    }

    #[test]
    fn spread_offset_stays_inside_its_slot() {
        let window = StdDuration::from_secs(60);
        let count = 1000;
        let slot = window / 1000;
        for index in 0..count {
            for seed in [0, 1, u64::MAX / 2, u64::MAX] {
                let offset = redrive_spread_offset(index, count, window, seed);
                let start = slot * u32::try_from(index).unwrap();
                assert!(
                    offset >= start && offset < start + slot,
                    "row {index} seed {seed}: {offset:?} outside slot {start:?}+{slot:?}"
                );
            }
        }
    }

    #[test]
    fn spread_offset_jitters_by_seed() {
        let window = StdDuration::from_secs(60);
        let offsets: std::collections::HashSet<_> = (0..20_u64)
            .map(|seed| redrive_spread_offset(3, 10, window, seed.wrapping_mul(0x9e37_79b9)))
            .collect();
        assert!(offsets.len() > 1, "seeds must move a row inside its slot");
        assert_eq!(
            redrive_spread_offset(3, 10, window, 42),
            redrive_spread_offset(3, 10, window, 42),
            "the offset is deterministic"
        );
    }

    /// A window of 2^40 s made `slot * mix64(seed)` pass `u128::MAX`. A
    /// debug build panicked, and a release build wrapped the jitter.
    #[test]
    fn spread_offset_does_not_overflow_for_a_long_window() {
        let window = StdDuration::from_secs(1 << 40);
        for seed in [1, 7, u64::MAX] {
            let offset = redrive_spread_offset(0, 1, window, seed);
            assert!(offset < window, "seed {seed}: {offset:?} >= {window:?}");
        }
        assert!(redrive_spread_offset(0, 1, StdDuration::MAX, u64::MAX) < StdDuration::MAX);
    }

    /// The split product equals the plain one when the plain one fits.
    #[test]
    fn spread_offset_nanos_matches_the_unsplit_formula() {
        for slot in [0_u128, 1, 999, 60_000_000_000, u128::from(u64::MAX)] {
            for seed in [0, 1, 42, u64::MAX] {
                let mix = mix64(seed);
                let plain = (slot * u128::from(mix)) >> 64;
                assert_eq!(spread_offset_nanos(0, 1, slot, mix), plain);
            }
        }
    }

    #[test]
    fn spread_offset_is_zero_for_an_empty_window() {
        assert_eq!(
            redrive_spread_offset(5, 10, StdDuration::ZERO, 7),
            StdDuration::ZERO
        );
    }

    #[test]
    fn deadline_window_starts_after_the_slot_on_both_clocks() {
        let db_now = "2026-01-01T00:00:00Z".parse::<Timestamp>().unwrap();
        let slot = db_now + jiff::SignedDuration::from_secs(45);
        // Host 30 s behind the database: the database-clock slot is later.
        let behind = db_now - jiff::SignedDuration::from_secs(30);
        assert_eq!(deadline_window_start(slot, db_now, behind), slot);
        // Host 30 s ahead: the host-clock slot is later.
        let ahead = db_now + jiff::SignedDuration::from_secs(30);
        assert_eq!(
            deadline_window_start(slot, db_now, ahead),
            ahead + jiff::SignedDuration::from_secs(45)
        );
    }

    #[test]
    fn to_host_clock_keeps_the_offset_across_clock_skew() {
        let db_now = "2026-01-01T00:00:00Z".parse::<Timestamp>().unwrap();
        // The host runs 30 s ahead of the database.
        let host_now = db_now + jiff::SignedDuration::from_secs(30);
        let at = db_now + jiff::SignedDuration::from_secs(45);
        assert_eq!(
            to_host_clock(at, db_now, host_now),
            host_now + jiff::SignedDuration::from_secs(45)
        );
    }

    #[test]
    fn schedule_with_no_window_is_immediate() {
        let ids: Vec<Uuid> = (0..5).map(|_| Uuid::new_v4()).collect();
        assert_eq!(
            redrive_schedule(Timestamp::now(), StdDuration::ZERO, &ids),
            vec![None; 5]
        );
    }

    #[test]
    fn schedule_of_1000_rows_spreads_across_the_window() {
        // Issue #1832 AC: 1000 redriven tasks spread across the window.
        let now = Timestamp::now();
        let window = StdDuration::from_secs(60);
        let ids: Vec<Uuid> = (0..1000).map(|_| Uuid::new_v4()).collect();
        let schedule = redrive_schedule(now, window, &ids);
        assert_eq!(schedule.len(), 1000);

        let mut buckets = [0_u32; 10];
        let mut distinct = std::collections::HashSet::new();
        for at in &schedule {
            let at = at.expect("a non-zero window schedules every row");
            let offset = std::time::Duration::try_from(at - now).expect("never before now");
            assert!(offset < window, "{offset:?} is past the window");
            buckets[usize::try_from(offset.as_secs() / 6).unwrap()] += 1;
            distinct.insert(at);
        }
        assert_eq!(distinct.len(), 1000, "no two rows share an instant");
        assert_eq!(buckets, [100; 10], "each 6 s bucket gets 100 rows");
    }

    #[test]
    fn bulk_filter_effective_limit_clamps_at_1000() {
        let filter = BulkDlqFilter {
            limit: Some(9999),
            ..BulkDlqFilter::default()
        };
        assert_eq!(filter.effective_limit(), 1000);
    }

    #[test]
    fn bulk_filter_dry_run_defaults_to_false_from_json() {
        let filter: BulkDlqFilter = serde_json::from_str(r#"{"activity_name":"foo"}"#).unwrap();
        assert!(!filter.dry_run);
    }

    #[test]
    fn bulk_filter_serialization_roundtrip() {
        let filter = BulkDlqFilter {
            activity_name: Some("charge_card".into()),
            workflow_name: Some("billing".into()),
            queue_name: Some("low-pri".into()),
            min_attempts: Some(3),
            failed_after: None,
            failed_before: None,
            error_class: None,
            dlq_reason: None,
            failure_signature: None,
            limit: Some(200),
            dry_run: true,
            spread_secs: Some(30),
        };
        let json = serde_json::to_string(&filter).unwrap();
        let back: BulkDlqFilter = serde_json::from_str(&json).unwrap();
        assert_eq!(back.activity_name.as_deref(), Some("charge_card"));
        assert_eq!(back.workflow_name.as_deref(), Some("billing"));
        assert_eq!(back.queue_name.as_deref(), Some("low-pri"));
        assert_eq!(back.min_attempts, Some(3));
        assert_eq!(back.limit, Some(200));
        assert!(back.dry_run);
    }

    // ----- Failure signature derivation (issue #385) -----

    #[test]
    fn failure_signature_passes_through_clean_message() {
        assert_eq!(
            failure_signature("stripe: rate limited"),
            "stripe: rate limited"
        );
    }

    #[test]
    fn failure_signature_normalizes_uuid() {
        let sig = failure_signature("order 550e8400-e29b-41d4-a716-446655440000 not found");
        assert_eq!(sig, "order <UUID> not found");
    }

    #[test]
    fn failure_signature_normalizes_decimal_runs() {
        let sig = failure_signature("timeout after 30000ms connecting to port 5432");
        assert_eq!(sig, "timeout after <NUM>ms connecting to port <NUM>");
    }

    #[test]
    fn failure_signature_pure_decimal_gte8_digits_is_num_not_hex() {
        // Pure decimal strings ≥8 digits must not be classified as <HEX>.
        let sig = failure_signature("error for user 12345678 in tenant 999999999");
        assert_eq!(sig, "error for user <NUM> in tenant <NUM>");
    }

    #[test]
    fn failure_signature_normalizes_long_hex_run() {
        let sig = failure_signature("checksum mismatch deadbeef0123cafe babe");
        // "deadbeef0123cafe" contains hex letters (d, e, a, b, e, f, c, a, f, e) → <HEX>;
        // "babe" is short → left intact.
        assert_eq!(sig, "checksum mismatch <HEX> babe");
    }

    #[test]
    fn failure_signature_normalizes_0x_prefixed_hex() {
        let sig = failure_signature("bad pointer 0xDEAD here");
        assert_eq!(sig, "bad pointer <HEX> here");
    }

    #[test]
    fn failure_signature_takes_first_line_only() {
        let sig = failure_signature("connection refused\n  at src/net.rs:42\n  backtrace...");
        assert_eq!(sig, "connection refused");
    }

    #[test]
    fn failure_signature_truncates_to_max_len() {
        let long = "x".repeat(500);
        let sig = failure_signature(&long);
        assert_eq!(sig.chars().count(), SIGNATURE_MAX_LEN);
    }

    #[test]
    fn failure_signature_is_deterministic_and_shard_stable() {
        let a = failure_signature("stripe charge ch_3Abc declined for user 1234");
        let b = failure_signature("stripe charge ch_3Abc declined for user 1234");
        assert_eq!(a, b);
        // Same root cause with different dynamic ids collapses identically.
        let c = failure_signature("stripe charge ch_3Abc declined for user 9999");
        assert_eq!(a, c);
    }

    // ----- Cause classifiers: dlq_reason / error_class (issue #613) -----

    fn poison_pill_json() -> String {
        DeadLetterReason::PoisonPill {
            crash_strikes: 3,
            last_worker_id: Some("worker-7".to_string()),
        }
        .to_string()
    }

    fn history_cap_json() -> String {
        DeadLetterReason::HistoryCapExceeded {
            count: 10_001,
            cap: 10_000,
            workflow_type: "big_wf".to_string(),
        }
        .to_string()
    }

    fn task_timeout_json() -> String {
        DeadLetterReason::WorkflowTaskTimeout {
            task_timeout_strikes: 3,
            timeout_secs: 30,
        }
        .to_string()
    }

    fn callback_exhausted_json() -> String {
        DeadLetterReason::CallbackDeliveryExhausted {
            delivery_id: Uuid::new_v4(),
            attempts: 10,
            last_status: Some(503),
            target: "https://hooks.example.com/x".to_string(),
        }
        .to_string()
    }

    #[test]
    fn dlq_reason_maps_every_typed_variant_to_snake_case() {
        assert_eq!(dlq_reason(&poison_pill_json()), "poison_pill");
        assert_eq!(dlq_reason(&history_cap_json()), "history_cap_exceeded");
        assert_eq!(dlq_reason(&task_timeout_json()), "workflow_task_timeout");
        assert_eq!(
            dlq_reason(&callback_exhausted_json()),
            "callback_delivery_exhausted"
        );
    }

    #[test]
    fn dlq_reason_plain_string_is_retry_exhaustion() {
        assert_eq!(dlq_reason("connection refused"), "retry_exhaustion");
        assert_eq!(dlq_reason(""), "retry_exhaustion");
    }

    #[test]
    fn dlq_reason_typed_activity_envelope_is_retry_exhaustion() {
        use crate::failure::{ActivityFailure, IntoActivityErrorString};
        let envelope = ActivityFailure::retryable("RateLimitExceeded", "429").into_error_payload();
        // An activity-failure envelope is NOT a DeadLetterReason, so it is not
        // an engine-authored quarantine — it is retry exhaustion.
        assert_eq!(dlq_reason(&envelope), "retry_exhaustion");
    }

    #[test]
    fn error_class_typed_envelope_uses_error_type() {
        use crate::failure::{ActivityFailure, IntoActivityErrorString};
        let circuit = ActivityFailure::non_retryable("CircuitOpen", "open").into_error_payload();
        assert_eq!(error_class(&circuit), "CircuitOpen");
        let panic = ActivityFailure::retryable("HandlerPanic", "boom").into_error_payload();
        assert_eq!(error_class(&panic), "HandlerPanic");
    }

    #[test]
    fn error_class_dead_letter_reason_uses_pascal_case_tag() {
        assert_eq!(error_class(&poison_pill_json()), "PoisonPill");
        assert_eq!(error_class(&history_cap_json()), "HistoryCapExceeded");
        assert_eq!(error_class(&task_timeout_json()), "WorkflowTaskTimeout");
        assert_eq!(
            error_class(&callback_exhausted_json()),
            "CallbackDeliveryExhausted"
        );
    }

    #[test]
    fn error_class_plain_string_uses_normalized_leading_token() {
        assert_eq!(error_class("connection refused"), "connection");
        assert_eq!(error_class("timeout while dialing host"), "timeout");
        // Leading token normalization collapses dynamic runs.
        assert_eq!(error_class("user_1234 not found"), "user_<NUM>");
        assert_eq!(error_class(""), "");
    }

    #[test]
    fn error_class_is_bounded_and_deterministic() {
        let long = "x".repeat(500);
        let class = error_class(&long);
        assert!(class.chars().count() <= ERROR_CLASS_MAX_LEN);
        assert_eq!(error_class(&long), class);
    }

    #[test]
    fn error_class_trims_padded_error_type_for_round_trip() {
        use crate::failure::{ActivityFailure, IntoActivityErrorString};
        // A typed envelope whose error_type carries surrounding whitespace must
        // classify to the trimmed class. Then the facet key round-trips through
        // the trimming bulk-filter validator (issue #613).
        let padded = ActivityFailure::non_retryable("  CircuitOpen  ", "open").into_error_payload();
        assert_eq!(error_class(&padded), "CircuitOpen");
    }

    #[test]
    fn cause_classifiers_are_deterministic() {
        let e = poison_pill_json();
        assert_eq!(dlq_reason(&e), dlq_reason(&e));
        assert_eq!(error_class(&e), error_class(&e));
        assert_eq!(failure_signature(&e), failure_signature(&e));
    }

    #[test]
    fn bulk_filter_is_not_empty_when_only_a_cause_is_set() {
        let f = BulkDlqFilter {
            dlq_reason: Some("poison_pill".to_string()),
            ..Default::default()
        };
        assert!(!f.is_empty());
        assert!(f.has_cause_filter());

        let ec = BulkDlqFilter {
            error_class: Some("CircuitOpen".to_string()),
            ..Default::default()
        };
        assert!(!ec.is_empty());

        let fs = BulkDlqFilter {
            failure_signature: Some("boom".to_string()),
            ..Default::default()
        };
        assert!(!fs.is_empty());
    }

    #[test]
    fn bulk_filter_empty_and_has_cause_helpers() {
        let empty = BulkDlqFilter::default();
        assert!(empty.is_empty());
        assert!(!empty.has_cause_filter());

        let structural = BulkDlqFilter {
            activity_name: Some("send_email".to_string()),
            ..Default::default()
        };
        assert!(!structural.is_empty());
        assert!(!structural.has_cause_filter());
    }

    #[test]
    fn cause_matches_uses_exact_equality() {
        let f = BulkDlqFilter {
            dlq_reason: Some("poison_pill".to_string()),
            ..Default::default()
        };
        assert!(f.cause_matches(&poison_pill_json()));
        assert!(!f.cause_matches(&task_timeout_json()));
        assert!(!f.cause_matches("connection refused"));

        // No cause filter matches everything.
        let none = BulkDlqFilter::default();
        assert!(none.cause_matches("anything"));

        // error_class is exact, not case-folded.
        let ec = BulkDlqFilter {
            error_class: Some("poisonpill".to_string()),
            ..Default::default()
        };
        assert!(!ec.cause_matches(&poison_pill_json()));
    }

    #[test]
    fn cause_matches_ands_multiple_cause_dimensions() {
        let both = BulkDlqFilter {
            dlq_reason: Some("poison_pill".to_string()),
            error_class: Some("PoisonPill".to_string()),
            ..Default::default()
        };
        assert!(both.cause_matches(&poison_pill_json()));

        let mismatch = BulkDlqFilter {
            dlq_reason: Some("poison_pill".to_string()),
            error_class: Some("WorkflowTaskTimeout".to_string()),
            ..Default::default()
        };
        assert!(!mismatch.cause_matches(&poison_pill_json()));
    }

    #[test]
    fn group_dimension_wire_round_trips_cause_dims() {
        assert_eq!(DlqGroupDimension::DlqReason.as_wire(), "dlq_reason");
        assert_eq!(DlqGroupDimension::ErrorClass.as_wire(), "error_class");
        assert_eq!(
            DlqGroupDimension::from_wire("dlq_reason"),
            Some(DlqGroupDimension::DlqReason)
        );
        assert_eq!(
            DlqGroupDimension::from_wire("error_class"),
            Some(DlqGroupDimension::ErrorClass)
        );
        assert_eq!(DlqGroupDimension::from_wire("nope"), None);
    }

    #[test]
    fn params_parse_cause_group_by_and_still_reject_unknown() {
        let p = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "dlq_reason"), ("group_by", "error_class")]),
            Timestamp::now(),
        )
        .expect("valid");
        assert_eq!(
            p.group_by,
            vec![DlqGroupDimension::DlqReason, DlqGroupDimension::ErrorClass]
        );

        let err = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "bogus_dim")]),
            Timestamp::now(),
        )
        .expect_err("unknown dim must still error");
        assert!(
            err.contains("dlq_reason"),
            "message should list new dims: {err}"
        );
        assert!(
            err.contains("error_class"),
            "message should list new dims: {err}"
        );
    }

    #[test]
    fn merge_groups_by_dlq_reason() {
        let params = DlqAggregateParams {
            group_by: vec![DlqGroupDimension::DlqReason],
            ..Default::default()
        };
        let partials = vec![
            DlqAggregatePartial {
                total: 5,
                filtered_total: 4,
                groups: vec![raw_group(&[Some("poison_pill")], 4, &["a"])],
            },
            DlqAggregatePartial {
                total: 3,
                filtered_total: 2,
                groups: vec![raw_group(&[Some("poison_pill")], 2, &["b"])],
            },
        ];
        let resp = merge_dlq_aggregates(&params, partials);
        assert_eq!(resp.groups.len(), 1);
        assert_eq!(resp.groups[0].count, 6);
        assert_eq!(resp.groups[0].key["dlq_reason"], "poison_pill");
    }

    // ----- Parameter parsing & validation (issue #385) -----

    fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
        items
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn params_parse_single_group_by() {
        let p = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "workflow_name")]),
            Timestamp::now(),
        )
        .expect("valid");
        assert_eq!(p.group_by, vec![DlqGroupDimension::WorkflowName]);
        assert_eq!(p.limit_groups, DEFAULT_LIMIT_GROUPS);
        assert_eq!(p.samples_per_group, DEFAULT_SAMPLES_PER_GROUP);
    }

    #[test]
    fn params_parse_hierarchical_group_by_preserves_order() {
        let p = DlqAggregateParams::from_query_pairs(
            &pairs(&[
                ("group_by", "workflow_name"),
                ("group_by", "failure_signature"),
            ]),
            Timestamp::now(),
        )
        .expect("valid");
        assert_eq!(
            p.group_by,
            vec![
                DlqGroupDimension::WorkflowName,
                DlqGroupDimension::FailureSignature
            ]
        );
    }

    #[test]
    fn params_dedupe_repeated_group_by() {
        let p = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "queue_name"), ("group_by", "queue_name")]),
            Timestamp::now(),
        )
        .expect("valid");
        assert_eq!(p.group_by, vec![DlqGroupDimension::QueueName]);
    }

    #[test]
    fn params_require_at_least_one_group_by() {
        let err = DlqAggregateParams::from_query_pairs(
            &pairs(&[("limit_groups", "10")]),
            Timestamp::now(),
        )
        .unwrap_err();
        assert!(err.contains("at least one group_by"), "{err}");
    }

    #[test]
    fn params_reject_unknown_group_by() {
        let err = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "tenant_id")]),
            Timestamp::now(),
        )
        .unwrap_err();
        assert!(err.contains("unknown group_by dimension"), "{err}");
    }

    #[test]
    fn params_reject_invalid_time_bucket() {
        let err = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "time_bucket"), ("time_bucket", "week")]),
            Timestamp::now(),
        )
        .unwrap_err();
        assert!(err.contains("invalid time_bucket"), "{err}");
    }

    #[test]
    fn params_reject_limit_groups_out_of_range() {
        let err = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "queue_name"), ("limit_groups", "9999")]),
            Timestamp::now(),
        )
        .unwrap_err();
        assert!(err.contains("limit_groups"), "{err}");

        let err_zero = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "queue_name"), ("limit_groups", "0")]),
            Timestamp::now(),
        )
        .unwrap_err();
        assert!(err_zero.contains("limit_groups"), "{err_zero}");
    }

    #[test]
    fn params_reject_samples_per_group_out_of_range() {
        let err = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "queue_name"), ("samples_per_group", "50")]),
            Timestamp::now(),
        )
        .unwrap_err();
        assert!(err.contains("samples_per_group"), "{err}");
    }

    #[test]
    fn params_reject_malformed_duration() {
        let err = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "queue_name"), ("since", "yesterday")]),
            Timestamp::now(),
        )
        .unwrap_err();
        assert!(err.contains("invalid since"), "{err}");
    }

    #[test]
    fn params_parse_relative_since_duration() {
        let now = Timestamp::now();
        let p = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "queue_name"), ("since", "24h")]),
            now,
        )
        .expect("valid");
        let since = p.since.expect("since set");
        let delta = (now - since).as_secs();
        assert!((86_390..=86_410).contains(&delta), "delta was {delta}");
    }

    #[test]
    fn params_parse_rfc3339_since() {
        let p = DlqAggregateParams::from_query_pairs(
            &pairs(&[
                ("group_by", "queue_name"),
                ("since", "2026-05-18T03:00:00Z"),
            ]),
            Timestamp::now(),
        )
        .expect("valid");
        assert_eq!(
            crate::time::rfc3339_opts(p.since.unwrap(), crate::time::SecondsFormat::Secs, true),
            "2026-05-18T03:00:00Z"
        );
    }

    #[test]
    fn params_reject_negative_min_attempts() {
        let err = DlqAggregateParams::from_query_pairs(
            &pairs(&[("group_by", "queue_name"), ("min_attempts", "-1")]),
            Timestamp::now(),
        )
        .unwrap_err();
        assert!(err.contains("min_attempts"), "{err}");
    }

    // ----- Merge logic (issue #385) -----

    fn raw_group(values: &[Option<&str>], count: i64, samples: &[&str]) -> DlqRawGroup {
        DlqRawGroup {
            key: values.iter().map(|v| v.map(str::to_string)).collect(),
            count,
            first_seen: None,
            last_seen: None,
            sample_ids: samples.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    #[test]
    fn merge_sums_counts_across_shards() {
        let params = DlqAggregateParams {
            group_by: vec![DlqGroupDimension::QueueName],
            ..Default::default()
        };
        let partials = vec![
            DlqAggregatePartial {
                total: 10,
                filtered_total: 6,
                groups: vec![raw_group(&[Some("email")], 4, &["a"])],
            },
            DlqAggregatePartial {
                total: 8,
                filtered_total: 5,
                groups: vec![raw_group(&[Some("email")], 3, &["b"])],
            },
        ];
        let resp = merge_dlq_aggregates(&params, partials);
        assert_eq!(resp.total, 18);
        assert_eq!(resp.filtered_total, 11);
        assert_eq!(resp.groups.len(), 1);
        assert_eq!(resp.groups[0].count, 7);
        assert_eq!(resp.groups[0].key["queue_name"], "email");
        assert!(!resp.truncated);
    }

    #[test]
    fn merge_caps_samples_per_group() {
        let params = DlqAggregateParams {
            group_by: vec![DlqGroupDimension::QueueName],
            samples_per_group: 2,
            ..Default::default()
        };
        let partials = vec![
            DlqAggregatePartial {
                total: 0,
                filtered_total: 3,
                groups: vec![raw_group(&[Some("q")], 3, &["a", "b"])],
            },
            DlqAggregatePartial {
                total: 0,
                filtered_total: 2,
                groups: vec![raw_group(&[Some("q")], 2, &["c", "d"])],
            },
        ];
        let resp = merge_dlq_aggregates(&params, partials);
        assert_eq!(resp.groups[0].sample_dead_letter_ids.len(), 2);
    }

    #[test]
    fn merge_rolls_long_tail_into_other_and_reconciles() {
        let params = DlqAggregateParams {
            group_by: vec![DlqGroupDimension::FailureSignature],
            limit_groups: 2,
            ..Default::default()
        };
        let partials = vec![DlqAggregatePartial {
            total: 100,
            filtered_total: 100,
            groups: vec![
                raw_group(&[Some("sig-a")], 50, &["a"]),
                raw_group(&[Some("sig-b")], 30, &["b"]),
                raw_group(&[Some("sig-c")], 15, &["c"]),
                raw_group(&[Some("sig-d")], 5, &["d"]),
            ],
        }];
        let resp = merge_dlq_aggregates(&params, partials);
        assert!(resp.truncated);
        // 2 top groups + 1 _other rollup.
        assert_eq!(resp.groups.len(), 3);
        assert_eq!(resp.groups[0].count, 50);
        assert_eq!(resp.groups[1].count, 30);
        let other = resp.groups.last().unwrap();
        assert_eq!(other.key["_other"], true);
        assert_eq!(other.count, 20);
        // Totals reconcile: sum of group counts == filtered_total.
        let sum: i64 = resp.groups.iter().map(|g| g.count).sum();
        assert_eq!(sum, resp.filtered_total);
    }

    #[test]
    fn merge_orders_groups_by_descending_count() {
        let params = DlqAggregateParams {
            group_by: vec![DlqGroupDimension::QueueName],
            ..Default::default()
        };
        let partials = vec![DlqAggregatePartial {
            total: 0,
            filtered_total: 60,
            groups: vec![
                raw_group(&[Some("small")], 10, &[]),
                raw_group(&[Some("big")], 50, &[]),
            ],
        }];
        let resp = merge_dlq_aggregates(&params, partials);
        assert_eq!(resp.groups[0].key["queue_name"], "big");
        assert_eq!(resp.groups[1].key["queue_name"], "small");
    }

    #[test]
    fn merge_renders_hierarchical_key() {
        let params = DlqAggregateParams {
            group_by: vec![
                DlqGroupDimension::WorkflowName,
                DlqGroupDimension::FailureSignature,
            ],
            ..Default::default()
        };
        let partials = vec![DlqAggregatePartial {
            total: 0,
            filtered_total: 1,
            groups: vec![raw_group(
                &[Some("onboarding"), Some("stripe: rate limited")],
                1,
                &["x"],
            )],
        }];
        let resp = merge_dlq_aggregates(&params, partials);
        assert_eq!(resp.groups[0].key["workflow_name"], "onboarding");
        assert_eq!(
            resp.groups[0].key["failure_signature"],
            "stripe: rate limited"
        );
    }

    #[test]
    fn merge_renders_null_for_missing_dimension_value() {
        let params = DlqAggregateParams {
            group_by: vec![DlqGroupDimension::ActivityName],
            ..Default::default()
        };
        let partials = vec![DlqAggregatePartial {
            total: 0,
            filtered_total: 1,
            groups: vec![raw_group(&[None], 1, &["x"])],
        }];
        let resp = merge_dlq_aggregates(&params, partials);
        assert!(resp.groups[0].key["activity_name"].is_null());
    }

    #[test]
    fn dimension_wire_round_trip() {
        for dim in [
            DlqGroupDimension::WorkflowName,
            DlqGroupDimension::ActivityName,
            DlqGroupDimension::QueueName,
            DlqGroupDimension::TaskType,
            DlqGroupDimension::TimeBucket,
            DlqGroupDimension::FailureSignature,
        ] {
            assert_eq!(DlqGroupDimension::from_wire(dim.as_wire()), Some(dim));
        }
    }

    #[test]
    fn time_bucket_formats() {
        let ts = "2026-05-18T03:42:17Z".parse::<Timestamp>().unwrap();
        assert_eq!(
            TimeBucketGranularity::Hour.format(ts),
            "2026-05-18T03:00:00Z"
        );
        assert_eq!(TimeBucketGranularity::Day.format(ts), "2026-05-18");
    }

    #[test]
    fn dead_letter_entry_serializes_to_json() {
        let entry = NewDeadLetterEntry {
            original_task_id: Uuid::new_v4(),
            queue_name: "billing".into(),
            task_type: "ACTIVITY".into(),
            workflow_exec_id: None,
            activity_name: Some("charge_card".into()),
            input: serde_json::json!({"amount": 99.99}),
            error: "payment declined".into(),
            attempts: 5,
            owner: None,
            severity: None,
        };

        let json = serde_json::to_string(&entry).expect("should serialize");
        let back: NewDeadLetterEntry = serde_json::from_str(&json).expect("should deserialize");

        assert_eq!(back.queue_name, "billing");
        assert_eq!(back.attempts, 5);
    }
}
