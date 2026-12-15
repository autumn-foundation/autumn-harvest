//! One retention tick on one shard.

#[cfg(feature = "db")]
use jiff_diesel::ToDiesel;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

#[cfg(feature = "db")]
use diesel::prelude::*;
#[cfg(feature = "db")]
use diesel::sql_types::{Array, BigInt, Nullable, Text, Timestamptz, Uuid as SqlUuid};
#[cfg(feature = "db")]
use diesel_async::{AsyncConnection, RunQueryDsl};
use jiff::Timestamp;

#[cfg(feature = "db")]
use crate::error::{HarvestError, HarvestResult, database_error};
#[cfg(feature = "db")]
use crate::schema::harvest_workflow_executions;
#[cfg(feature = "db")]
use crate::telemetry::MetricsRecorder;
use crate::types::ShardId;

use super::archiver::HistoryArchiver;
use super::candidate::CandidateDeleteOutcome;
use super::candidate::candidate_scan_sql;
use super::candidate::delete_candidate_execution;
use super::candidate::read_candidate_hold;
use super::config::RetentionConfig;
use super::legal_hold::legal_hold_active;
use super::scan::CandidateExecution;
use super::scan::RetentionLeaseGuard;
use super::scan::RetentionScanCursor;
use super::scan::ShardTickOutcome;
use super::skip::release_active_id;
use super::skip::routine_skip_candidate;
use super::skip::should_skip_candidate;

#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_shard_tick(
    pool: crate::worker::DbPool,
    shard: ShardId,
    fence_key: ShardId,
    now: Timestamp,
    config: &RetentionConfig,
    archiver: Option<Arc<dyn HistoryArchiver>>,
    start_cursor: Option<RetentionScanCursor>,
    _metrics: Arc<dyn MetricsRecorder>,
    offloader: Option<Arc<crate::payload_store::PayloadOffloader>>,
    all_pools: &crate::shard::ShardedDbPool,
) -> HarvestResult<ShardTickOutcome> {
    let mut outcome = ShardTickOutcome {
        next_cursor: start_cursor,
        ..ShardTickOutcome::default()
    };
    let mut cursor = start_cursor;
    let mut wrapped = false;
    let mut remaining = config.batch_size;
    let mut has_failed = false;

    // Per-type effective cutoff pushed into the candidate SELECT (issue #737,
    // PR #990). The rejected design is a single loose cutoff
    // (`now - min(all ages)`) and then a Rust per-candidate skip. That selects,
    // claims, and re-skips the not-yet-eligible rows of a long-retained type
    // every tick. It consumes batch budget and starves newer expired rows of a
    // shorter policy. Instead, build one (name, cutoff) pair per override. The
    // SQL COALESCE resolves the effective cutoff of each row. Only
    // genuinely-eligible rows are selected, so mixed-policy deployments never
    // starve.
    //
    // `override_cut_names[i]` ↔ `override_cuts[i]` are kept in lockstep (unnest
    // requires equal-length arrays). A non-overridden type falls through COALESCE
    // to `global_fallback`, the global `max_age` cutoff. With no global age, it
    // falls to `'-infinity'`, so it is never selected.
    let mut override_cut_names: Vec<String> = Vec::new();
    let mut override_cuts: Vec<Timestamp> = Vec::new();
    for (name, secs) in config.workflow_overrides() {
        // Fail safe: omit an unrepresentable override age. That is unreachable
        // for validated ages: MAX_MAX_AGE ≪ the range of a jiff timestamp. Its
        // rows are then never selected under a too-aggressive cutoff. With a global
        // `max_age` set they then fall back to it; without one they fall back to
        // `'-infinity'` (never selected). Retaining is the correct failure mode.
        if let Some(cut) = jiff::SignedDuration::try_from(Duration::from_secs(*secs))
            .ok()
            .and_then(|delta| now.checked_sub(delta).ok())
        {
            override_cut_names.push(name.clone());
            override_cuts.push(cut);
        }
    }
    // Per-tenant cutoffs (issue #1977), built the same way. The SQL tries the
    // tenant arm before the type arm, so a tenant override wins.
    let mut tenant_cut_names: Vec<String> = Vec::new();
    let mut tenant_cuts: Vec<Timestamp> = Vec::new();
    for (tenant, secs) in config.tenant_overrides() {
        if let Some(cut) = jiff::SignedDuration::try_from(Duration::from_secs(*secs))
            .ok()
            .and_then(|delta| now.checked_sub(delta).ok())
        {
            tenant_cut_names.push(tenant.clone());
            tenant_cuts.push(cut);
        }
    }
    // The global fallback cutoff for un-overridden types. `None` means "no global
    // age" (or an unrepresentable one — same fail-safe): the SQL uses an
    // `'-infinity'` literal so those types are never selected.
    let global_fallback: Option<Timestamp> = config
        .max_age()
        .and_then(|age| jiff::SignedDuration::try_from(age).ok())
        .and_then(|delta| now.checked_sub(delta).ok());

    // The candidate SQL excludes rows whose `sticky_worker_id` starts with
    // this prefix. The worker also writes that column, with its own id, when
    // it seals a run. Those rows stay candidates. Only a live lease excludes
    // a row.
    let lease_id = format!("retention-lease-{}", uuid::Uuid::new_v4());
    let guard = RetentionLeaseGuard {
        pool: pool.clone(),
        fence_key,
        lease_id: lease_id.clone(),
        active_ids: Arc::new(Mutex::new(Vec::new())),
        active: true,
    };

    // Reclaim `harvest_completion_deliveries` rows that resolved to
    // `DELIVERED` *after* their owning execution was already collected
    // (issue #921). A PENDING/INFLIGHT/FAILED row is deliberately kept when
    // its owner is collected below. The delivery may still need to retry or
    // await redrive. If that row *later* succeeds, nothing else revisits it.
    // The candidate loop iterates over still-live executions only. An
    // orphaned row has a `workflow_exec_id` that names no existing
    // execution. Without this, it carries its frozen result/error PII with
    // no retention bound. Scoped to `DELIVERED` only, like the existing
    // "not finished yet" rule of the per-candidate delete for
    // PENDING/INFLIGHT/FAILED rows. Runs once per shard tick, not per
    // candidate, because it is a table-wide reclaim.
    //
    // Issue #1823: a table-wide delete can run long. It asserts the fence in
    // its own transaction, so a bump waits for it even when the tick's guard
    // session ends first. See `replication::assert_fence_group`.
    {
        let mut conn = crate::replication::fenced_checkout(&pool).await?;
        let reclaimed = Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            crate::replication::assert_fence_group(conn, fence_key).await?;
            diesel::sql_query(
                "DELETE FROM harvest_completion_deliveries
                 WHERE state = 'DELIVERED'
                   AND NOT EXISTS (
                       SELECT 1 FROM harvest_workflow_executions
                       WHERE harvest_workflow_executions.id = harvest_completion_deliveries.workflow_exec_id
                   )",
            )
            .execute(conn)
            .await
            .map_err(database_error)
        }))
        .await?;
        outcome.deleted_count += reclaimed;
    }

    while remaining > 0 {
        // Check out a short-lived connection just to load and claim this batch of candidates in a single transaction
        let mut conn = crate::replication::fenced_checkout(&pool).await?;

        let lease_id_inner = lease_id.clone();
        let names_inner = override_cut_names.clone();
        let cuts_inner: Vec<_> = override_cuts.iter().map(|cut| cut.to_diesel()).collect();
        let tenant_names_inner = tenant_cut_names.clone();
        let tenant_cuts_inner: Vec<_> = tenant_cuts.iter().map(|cut| cut.to_diesel()).collect();
        let candidates = Box::pin(
            conn.transaction::<Vec<CandidateExecution>, HarvestError, _>(async |conn| {
                // The claim asserts the fence in its own transaction (issue
                // #1823). See the reclaim above.
                crate::replication::assert_fence_group(conn, fence_key).await?;
                // Push the exact per-type effective cutoff of each row into the
                // predicate (issue #737, PR #990). The correlated `unnest`
                // subquery resolves the override cutoff for the workflow_name of
                // the row. COALESCE falls through to the global cutoff ($3). With
                // no global age, it falls to `'-infinity'`, so a non-overridden
                // never-delete type is never selected. Only genuinely-eligible
                // rows are returned. The not-yet-eligible backlog of a
                // long-retained type can neither consume the batch budget nor
                // starve newer expired rows of a shorter policy.
                //
                // Two query-string variants keep the bind numbering unambiguous.
                // With a global age, the fallback is bound as $3. Without one, it
                // is the `'-infinity'` literal, and the cursor/limit binds shift
                // down by one.
                let sql = candidate_scan_sql(global_fallback.is_some());
                // Bind order maps to $1..$N regardless of textual position. The
                // override arrays ($1/$2) are always bound; $3 is the global
                // fallback only in the global-age variant. The tenant arrays
                // are always bound last (issue #1977).
                let query = diesel::sql_query(sql)
                    .bind::<Array<Text>, _>(names_inner)
                    .bind::<Array<Timestamptz>, _>(cuts_inner);
                let rows = if let Some(fallback) = global_fallback {
                    query
                        .bind::<Timestamptz, _>(fallback.to_diesel())
                        .bind::<Nullable<Timestamptz>, _>(
                            cursor.map(|it| it.completed_at).to_diesel(),
                        )
                        .bind::<Nullable<SqlUuid>, _>(cursor.map(|it| it.id))
                        .bind::<BigInt, _>(i64::try_from(remaining).unwrap_or(i64::MAX))
                        .bind::<Array<Text>, _>(tenant_names_inner)
                        .bind::<Array<Timestamptz>, _>(tenant_cuts_inner)
                        .load::<CandidateExecution>(conn)
                        .await
                } else {
                    query
                        .bind::<Nullable<Timestamptz>, _>(
                            cursor.map(|it| it.completed_at).to_diesel(),
                        )
                        .bind::<Nullable<SqlUuid>, _>(cursor.map(|it| it.id))
                        .bind::<BigInt, _>(i64::try_from(remaining).unwrap_or(i64::MAX))
                        .bind::<Array<Text>, _>(tenant_names_inner)
                        .bind::<Array<Timestamptz>, _>(tenant_cuts_inner)
                        .load::<CandidateExecution>(conn)
                        .await
                }
                .map_err(database_error)?;

                if !rows.is_empty() {
                    let ids: Vec<uuid::Uuid> = rows.iter().map(|r| r.id).collect();
                    diesel::update(
                        harvest_workflow_executions::table
                            .filter(harvest_workflow_executions::id.eq_any(ids)),
                    )
                    .set(harvest_workflow_executions::sticky_worker_id.eq(Some(lease_id_inner)))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;
                }

                Ok(rows)
            }),
        )
        .await?;

        // Release the checked-out connection immediately back to the pool
        drop(conn);

        if !candidates.is_empty() {
            let ids: Vec<uuid::Uuid> = candidates.iter().map(|r| r.id).collect();
            guard
                .active_ids
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(ids);
        }

        if candidates.is_empty() {
            // Prevent same-tick rescanning/wrapping if we have encountered any failures
            if cursor.is_some() && !wrapped && !has_failed {
                cursor = None;
                wrapped = true;
                continue;
            }
            outcome.next_cursor = cursor;
            break;
        }

        let mut batch_failed = false;
        for candidate in candidates {
            let completed_at = candidate.completed_at;
            let candidate_cursor = RetentionScanCursor {
                completed_at,
                id: candidate.id,
            };
            cursor = Some(candidate_cursor);
            outcome.candidate_count += 1;
            remaining = remaining.saturating_sub(1);

            // Checkout a connection to run candidate dependency validations
            let mut conn = crate::replication::fenced_checkout(&pool).await?;

            // --- Per-candidate retention decision (issue #737) ------------
            // This is the single seam where a candidate's fate is decided.
            // Resolve the effective max-age for THIS workflow type (override
            // or global fallback), then gate on it before any archive/delete.
            // Future policies (#747 legal hold, #752 tiered summary) hook in
            // here.
            //
            // Legal hold (issue #747) is the FIRST gate. It precedes archival
            // (#345 hook below), delete, and the metric emission. So
            // `harvest.retention.deleted` never increments for a held id. An
            // active hold (`legal_hold_active`) exempts the history of this
            // execution from retention until the hold is released or expires.
            // Evaluated against the `now` of the tick, the clock of the SELECT
            // cutoff, so the decision matches candidate selection.
            if legal_hold_active(candidate.legal_hold_set_at, candidate.legal_hold_until, now) {
                routine_skip_candidate(
                    &mut conn,
                    candidate.id,
                    candidate_cursor,
                    has_failed,
                    &mut outcome,
                    &guard.active_ids,
                )
                .await?;
                continue;
            }
            // NB (PR #990): the candidate SELECT pushes the exact per-type
            // cutoff of each row into SQL. So the two skip branches below
            // (`effective_max_age == None` and `completed_at >= resolved_cutoff`)
            // are effectively unreachable. No not-yet-eligible or never-delete
            // row is ever selected. They are kept as cheap defense-in-depth. The
            // `should_skip_candidate` chain-link check below still needs the
            // RESOLVED per-type cutoff, which is derived here.
            // Issue #1977: a tenant override wins over the type override.
            let Some(age) =
                config.effective_max_age_for(&candidate.workflow_name, candidate.tenant.as_deref())
            else {
                // Neither an override nor a global max-age applies to this
                // type: never delete it. Routine skip.
                routine_skip_candidate(
                    &mut conn,
                    candidate.id,
                    candidate_cursor,
                    has_failed,
                    &mut outcome,
                    &guard.active_ids,
                )
                .await?;
                continue;
            };
            let Some(resolved_cutoff) = jiff::SignedDuration::try_from(age)
                .ok()
                .and_then(|age| now.checked_sub(age).ok())
            else {
                // Unrepresentable cutoff. That is unreachable for validated ages,
                // which MAX_MAX_AGE bounds far inside the range of a jiff timestamp.
                // Fail safe toward RETAINING the row rather than deleting it. A zero
                // fallback would make `resolved_cutoff = now`, deleting nearly
                // every completed row — the wrong failure mode for a retention
                // janitor. Routine skip.
                routine_skip_candidate(
                    &mut conn,
                    candidate.id,
                    candidate_cursor,
                    has_failed,
                    &mut outcome,
                    &guard.active_ids,
                )
                .await?;
                continue;
            };
            if completed_at >= resolved_cutoff {
                // The loosest-cutoff SQL pre-filter is a superset; this type is
                // not old enough under its own effective age. Routine skip, and
                // record its age for tuning observability (as the existing
                // should_skip branch does for not-yet-collectable candidates).
                let skipped_age = now
                    .duration_since(completed_at)
                    .as_secs()
                    .max(0)
                    .cast_unsigned();
                outcome.oldest_age_secs_skipped = Some(
                    outcome
                        .oldest_age_secs_skipped
                        .map_or(skipped_age, |existing| existing.max(skipped_age)),
                );
                routine_skip_candidate(
                    &mut conn,
                    candidate.id,
                    candidate_cursor,
                    has_failed,
                    &mut outcome,
                    &guard.active_ids,
                )
                .await?;
                continue;
            }

            // Pass the per-type `resolved_cutoff`, not the loose cutoff. The
            // continue-as-new chain-link check of should_skip_candidate compares
            // `completed_at >= $cutoff`. It is correct only with the cutoff of this type.
            if should_skip_candidate(&mut conn, &candidate, resolved_cutoff).await? {
                let skipped_age = now
                    .duration_since(completed_at)
                    .as_secs()
                    .max(0)
                    .cast_unsigned();
                outcome.oldest_age_secs_skipped = Some(
                    outcome
                        .oldest_age_secs_skipped
                        .map_or(skipped_age, |existing| existing.max(skipped_age)),
                );
                routine_skip_candidate(
                    &mut conn,
                    candidate.id,
                    candidate_cursor,
                    has_failed,
                    &mut outcome,
                    &guard.active_ids,
                )
                .await?;
                continue;
            }

            // Best-effort pre-archival legal-hold re-read (issue #747):
            // a hold placed between candidate selection and now must not be
            // archived to cold storage. This NARROWS the archival window but
            // does not fully close it. A hold that lands DURING the
            // multi-second archival network call below can still be archived.
            // The authoritative FOR UPDATE re-check in
            // `delete_candidate_execution` then skips it at delete time. That
            // residual is acceptable. The row is preserved in place, never
            // deleted. The archive of an about-to-be-held copy leaks a
            // cold-storage copy but loses no data. No row lock is held across
            // the archival network call, deliberately. Runs before dry-run
            // too, so a held row is never counted.
            match read_candidate_hold(&mut conn, candidate.id).await {
                Ok((set_at, until)) if legal_hold_active(set_at, until, now) => {
                    routine_skip_candidate(
                        &mut conn,
                        candidate.id,
                        candidate_cursor,
                        has_failed,
                        &mut outcome,
                        &guard.active_ids,
                    )
                    .await?;
                    continue;
                }
                Ok(_) => {}
                Err(err) => {
                    // Fail safe toward RETAINING on uncertainty (the retention
                    // janitor's correct failure mode): do not archive/delete.
                    has_failed = true;
                    batch_failed = true;
                    tracing::error!(candidate_id = %candidate.id, error = %err, "failed to re-read legal hold before archival; skipping deletion");
                    break;
                }
            }

            let mut doc = None;
            if !config.dry_run && archiver.is_some() {
                let exec_id = crate::types::ExecutionId::from_uuid(candidate.id);
                // Inflate offloaded references before archiving. The archive then
                // holds the payload bytes, not references to blobs that retention
                // deletes next. Issue #524.
                //
                // Do not decode codec envelopes. The archive keeps the stored
                // form, so a codec keeps the payloads ciphertext. A decode with
                // the identity registry also fails on the first envelope, and
                // retention then never archives the run. Issue #1983.
                let load_result = crate::store::load_history_inflated_undecoded(
                    &mut conn,
                    exec_id,
                    offloader.as_deref(),
                )
                .await;
                match load_result {
                    Ok(history) => {
                        let req = crate::history_export::HistoryExportRequest {
                            workflow_name: candidate.workflow_name.clone(),
                            // Issue #698: carry the business `workflow_id` of the
                            // retention candidate. The archived history of a
                            // parent-aware / id-branching workflow then round-trips
                            // `ctx.info().workflow_id` into the JSON replay path.
                            workflow_id: Some(candidate.workflow_id.clone()),
                            // Issue #798: carry the execution's task queue so a
                            // `ctx.queue_name()`-branching workflow's archived
                            // history replays cleanly from cold storage.
                            queue_name: Some(candidate.queue_name.clone()),
                            execution_id: exec_id,
                            shard_id: shard.as_i32(),
                            state: candidate.state.clone(),
                            events: history.events,
                            exported_at: jiff::Timestamp::now(),
                            payload_policy: crate::history_export::HistoryPayloadPolicy::Full,
                            max_bytes: Some(usize::MAX),
                            // The archive never decodes (issue #1983), so an
                            // encoded cell leaves the headers out of the
                            // document. Plaintext never reaches cold storage
                            // (issue #2043).
                            context_headers: crate::history_export::export_headers(
                                candidate.context_headers.as_ref(),
                                None,
                                &mut crate::payload_codec::LossyDecodeOutcome::default(),
                            ),
                            // Issue #772: the archive is the LAST surviving copy
                            // before the row is deleted. A terminal
                            // (completed/continued) run can carry a recorded
                            // `SideEffectRecorded{Now}` deadline probe before its
                            // next command. With the execution_timeout / live
                            // deadline_at of the row, the archived document
                            // replays cleanly. It does not false-report
                            // non-determinism.
                            execution_timeout: candidate.execution_timeout,
                            deadline_at: candidate.deadline_at,
                            // Issue #698: carry the spawning-parent id (mirrors
                            // the deadline metadata above) so a parent-aware
                            // child's archived history round-trips its
                            // `parent_execution_id` into the JSON replay path.
                            parent_execution_id: candidate
                                .parent_id
                                .map(crate::types::ExecutionId::from_uuid),
                            // Issue #2082: the archive keeps the row's start source.
                            start_provenance: Some(crate::types::StartProvenance::from_row(
                                candidate.start_source.as_deref(),
                                candidate.continued_from_exec_id,
                            )),
                        };
                        match crate::history_export::export_history(req) {
                            Ok(document) => {
                                doc = Some((exec_id, document));
                            }
                            Err(error) => {
                                tracing::error!(
                                    execution_id = %exec_id,
                                    error = %error,
                                    "failed to serialize history export; skipping deletion"
                                );
                                has_failed = true;
                                batch_failed = true;
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        tracing::error!(
                            execution_id = %exec_id,
                            error = %error,
                            "failed to load history events for retention candidate; skipping deletion"
                        );
                        has_failed = true;
                        batch_failed = true;
                        break;
                    }
                }
            }

            // Drop/release the DB connection back to the pool before executing the slow network/filesystem archival await!
            drop(conn);

            let mut archive_success = true;
            if let Some((exec_id, document)) = doc
                && let Some(archiver) = &archiver
            {
                let timeout_dur = config.archival_timeout();
                match tokio::time::timeout(timeout_dur, archiver.archive(&document)).await {
                    Ok(Ok(())) => {
                        tracing::debug!(
                            execution_id = %exec_id,
                            "pre-retention archival hook completed successfully"
                        );
                    }
                    Ok(Err(error)) => {
                        tracing::error!(
                            execution_id = %exec_id,
                            error = %error,
                            "pre-retention archival hook failed; skipping deletion"
                        );
                        has_failed = true;
                        archive_success = false;
                        batch_failed = true;
                    }
                    Err(_) => {
                        tracing::error!(
                            execution_id = %exec_id,
                            timeout_secs = timeout_dur.as_secs(),
                            "pre-retention archival hook timed out; skipping deletion"
                        );
                        has_failed = true;
                        archive_success = false;
                        batch_failed = true;
                    }
                }
            }

            if !archive_success {
                break;
            }

            if config.dry_run {
                outcome.deleted_count += 1;
                // Per-type would-delete count (issue #737, AC7).
                *outcome
                    .deleted_by_workflow
                    .entry(candidate.workflow_name.clone())
                    .or_insert(0) += 1;
                if !has_failed {
                    outcome.next_cursor = Some(candidate_cursor);
                }
                continue;
            }

            // Check out a short-lived connection exclusively to execute the candidate deletion transaction
            let mut conn = crate::replication::fenced_checkout(&pool).await?;

            // Collect the candidate's offloaded blob references BEFORE deletion
            // (the rows cascade-delete with the execution). Issue #524.
            let candidate_exec_id = crate::types::ExecutionId::from_uuid(candidate.id);
            let candidate_blob_refs = if offloader.is_some() {
                match crate::store::load_payload_refs(&mut conn, candidate_exec_id).await {
                    Ok(refs) => refs,
                    Err(err) => {
                        has_failed = true;
                        batch_failed = true;
                        tracing::error!(candidate_id = %candidate.id, error = %err, "failed to load payload refs for blob GC; skipping deletion");
                        break;
                    }
                }
            } else {
                Vec::new()
            };

            match delete_candidate_execution(
                &mut conn,
                candidate.id,
                now,
                config.summary.as_ref(),
                fence_key,
            )
            .await
            {
                Err(err) => {
                    has_failed = true;
                    batch_failed = true;
                    tracing::error!(candidate_id = %candidate.id, error = %err, "failed to delete candidate execution");
                    break;
                }
                Ok(CandidateDeleteOutcome::SkippedHeld) => {
                    // A legal hold landed after selection (issue #747 BLOCKER 1):
                    // the delete-tx FOR UPDATE re-check found it active and
                    // aborted the delete. Treat exactly like a routine skip —
                    // no delete, no blob GC, no metric, no `has_failed`. The
                    // previously-loaded `candidate_blob_refs` are simply
                    // discarded; the rows still exist (nothing cascaded).
                    routine_skip_candidate(
                        &mut conn,
                        candidate.id,
                        candidate_cursor,
                        has_failed,
                        &mut outcome,
                        &guard.active_ids,
                    )
                    .await?;
                    continue;
                }
                Ok(
                    CandidateDeleteOutcome::SkippedStaging
                    | CandidateDeleteOutcome::SkippedNotTerminal
                    | CandidateDeleteOutcome::SkippedForkSource,
                ) => {
                    // A shard-rebalance staging vacate landed after selection
                    // (issue #1317 review, P1): the delete-tx FOR UPDATE
                    // re-check found `staging_vacated_state` set and aborted
                    // the delete. A redrive that reopened the run after the
                    // scan is handled the same way. So is a recorded fork made
                    // after the gate (issue #2122). Treat exactly like a
                    // routine skip, for the same reason as `SkippedHeld` above.
                    routine_skip_candidate(
                        &mut conn,
                        candidate.id,
                        candidate_cursor,
                        has_failed,
                        &mut outcome,
                        &guard.active_ids,
                    )
                    .await?;
                    continue;
                }
                Ok(CandidateDeleteOutcome::Deleted { summarized }) => {
                    // A summary row was written in the delete tx (issue #752).
                    if summarized {
                        outcome.summarized_count += 1;
                    }
                }
            }
            outcome.deleted_count += 1;
            // Per-type real-delete count (issue #737, AC7/AC8).
            *outcome
                .deleted_by_workflow
                .entry(candidate.workflow_name.clone())
                .or_insert(0) += 1;

            // After the execution row (and its refs) are durably gone, delete any
            // blob no longer referenced by a surviving execution. A blob still
            // referenced by e.g. a continue-as-new successor is left intact.
            // Issue #524.
            //
            // The check reads every database of the pool set, as the orphan
            // sweep does. A content-addressed store can be shared across
            // shards, so a key of this run can be live on another shard. The
            // check takes a connection from each pool, this one included, so
            // the tick drops its own connection first. A failed check deletes
            // no blob.
            drop(conn);
            if let Some(offloader) = &offloader
                && !candidate_blob_refs.is_empty()
            {
                let keys: Vec<String> = candidate_blob_refs
                    .iter()
                    .map(|b| b.blob_key.clone())
                    .collect();
                let released = crate::payload_orphans::release_unreferenced_blobs(
                    offloader.store().as_ref(),
                    &keys,
                    |keys| async move {
                        crate::payload_orphans::referenced_on_any_shard(all_pools, &keys).await
                    },
                )
                .await;
                if let Err(err) = released {
                    tracing::warn!(error = %err, "failed to batch-check residual blob references; leaving all blobs intact");
                }
            }

            release_active_id(&guard.active_ids, candidate.id);

            if !has_failed {
                outcome.next_cursor = Some(candidate_cursor);
            }
        }

        if batch_failed {
            break;
        }
    }

    tracing::debug!(shard = %shard, candidates = outcome.candidate_count, deleted = outcome.deleted_count, "retention shard tick");
    Ok(outcome)
}
