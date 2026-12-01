//! The run-chain route.

use super::db_access::{db_conn_for_execution, load_execution};
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use autumn_harvest::error::{HarvestError, HarvestResult, database_error};
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::schema::{harvest_workflow_executions, harvest_workflow_executions_ext};
use autumn_harvest::types::ExecutionId;
use autumn_harvest::{WorkflowEvent, store};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};
use diesel::{BoolExpressionMethods, ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::{AsyncPgConnection, RunQueryDsl};

/// Upper bound on the number of legacy `WorkflowContinuedAsNew` event hops the
/// run-chain gather will walk forward (issue #701). Bounds the best-effort
/// legacy path so a corrupt or unusually long chain can never spin.
pub const MAX_RUN_CHAIN_HOPS: usize = 128;

/// Upper bound on same-`workflow_id` candidate rows the legacy backward
/// reconstruction (issue #701) will scan. A pre-feature chain queried from its
/// tail has no back-link metadata. So reconstruction loads each candidate's
/// history to read its `WorkflowContinuedAsNew` linkage. This cap bounds that,
/// so a heavily id-reused `workflow_id` can never trigger an unbounded scan.
/// Above the cap the chain is served best-effort with `head_unknown = true`.
pub const MAX_LEGACY_CANDIDATES: usize = 256;

/// Outcome of legacy backward reconstruction (issue #701).
enum LegacyReconstruction {
    /// The chain was reconstructed from `WorkflowContinuedAsNew` linkage. `rows`
    /// are the ordered members and `head` is the resolved origin `exec_id`.
    Reconstructed {
        rows: Vec<autumn_harvest::run_chain::RunChainRow>,
        head: uuid::Uuid,
    },
    /// The same-`workflow_id` candidate set exceeded [`MAX_LEGACY_CANDIDATES`];
    /// reconstruction was skipped. Serve the fast-path rows best-effort but flag
    /// `head_unknown = true`.
    Overflowed,
}

/// Reconstruct a legacy continue-as-new chain by walking `WorkflowContinuedAsNew`
/// linkage across same-`workflow_id` rows, id-reuse-safe (issue #701).
///
/// Triggered only for a run with no back-link metadata (`first_exec_id` and
/// `continued_from_exec_id` both `NULL`). The indexed gather also could not
/// resolve it into a multi-run chain. That is a pre-feature chain queried from
/// its tail or a middle run, or a genuine standalone run. Post-feature chains
/// never reach here: their successors carry `first_exec_id`, so the fast
/// indexed gather is complete.
///
/// All members of a continue-as-new chain share the same `(workflow_name,
/// workflow_id)`. So candidates are gathered by that pair on the caller's
/// already held, shard-local connection. There is never a second acquire: the
/// whole run-chain gather relies on that pool-size-1 safety. Each candidate's
/// history is loaded undecoded, and only the typed `new_exec_id` is read, to
/// build the CAN linkage. Then
/// [`reconstruct_legacy_chain_order`](autumn_harvest::run_chain::reconstruct_legacy_chain_order)
/// walks backward to the origin and forward to the tail. A same-`workflow_id` run
/// reused for an unrelated logical run points its CAN event at a different
/// successor, so it is excluded by construction.
///
/// Cost: up to [`MAX_LEGACY_CANDIDATES`] history loads. This is the degraded
/// legacy path only; it is never hit for post-feature chains.
async fn reconstruct_legacy_run_chain(
    conn: &mut AsyncPgConnection,
    queried: &WorkflowExecution,
) -> HarvestResult<LegacyReconstruction> {
    // Gather same-(workflow_name, workflow_id) candidates on the queried row's
    // logical shard, capped. The `shard_id` filter is required: several
    // logical shards can share one physical Postgres database. An unscoped
    // scan would see same-id rows from other logical shards. Continue-as-new
    // chains are shard-local, so another shard's chain could consume the
    // candidate cap and wrongly overflow this shard's reconstruction.
    // `shard_id` is `Int4` (NOT NULL), so a plain equality filter is correct.
    // Fetch one over the cap so an overflow is detectable.
    let candidates: Vec<WorkflowExecution> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(&queried.workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(&queried.workflow_id))
        .filter(harvest_workflow_executions::shard_id.eq(queried.shard_id))
        .select(WorkflowExecution::as_select())
        .limit(i64::try_from(MAX_LEGACY_CANDIDATES + 1).unwrap_or(i64::MAX))
        .load(conn)
        .await
        .map_err(database_error)?;

    if candidates.len() > MAX_LEGACY_CANDIDATES {
        return Ok(LegacyReconstruction::Overflowed);
    }

    let by_id: std::collections::BTreeMap<uuid::Uuid, autumn_harvest::run_chain::RunChainRow> =
        candidates
            .iter()
            .map(|e| (e.id, run_row_from_execution(e)))
            .collect();

    // Build CAN linkage: (new_exec_id, predecessor_exec_id) for each candidate
    // that recorded a `WorkflowContinuedAsNew` event.
    let mut links: Vec<(uuid::Uuid, uuid::Uuid)> = Vec::new();
    for candidate in &candidates {
        let successor =
            continue_as_new_successor_on_conn(conn, ExecutionId::from_uuid(candidate.id)).await?;
        if let Some(successor_id) = successor {
            links.push((successor_id.as_uuid(), candidate.id));
        }
    }

    let ordered = autumn_harvest::run_chain::reconstruct_legacy_chain_order(
        queried.id,
        &links,
        MAX_RUN_CHAIN_HOPS,
    );

    // Project ordered member exec_ids back to their loaded rows. A member absent
    // from the candidate set (e.g. a retention-pruned successor) is skipped —
    // best-effort, never a 500.
    let rows: Vec<autumn_harvest::run_chain::RunChainRow> = ordered
        .iter()
        .filter_map(|id| by_id.get(id).cloned())
        .collect();
    // `rows.as_slice()` avoids the diesel `RunQueryDsl::first` method-resolution
    // ambiguity that a bare `rows.first()` triggers on a `Vec` of query rows.
    let head = match rows.as_slice() {
        [first, ..] => first.exec_id,
        [] => queried.id,
    };

    Ok(LegacyReconstruction::Reconstructed { rows, head })
}

/// Map a loaded `WorkflowExecution` row into the minimal `RunChainRow` the pure
/// [`autumn_harvest::run_chain::assemble_run_chain`] assembler consumes.
fn run_row_from_execution(execution: &WorkflowExecution) -> autumn_harvest::run_chain::RunChainRow {
    autumn_harvest::run_chain::RunChainRow {
        exec_id: execution.id,
        run_id: execution.run_id,
        workflow_id: execution.workflow_id.clone(),
        state: execution.state.clone(),
        started_at: execution.started_at,
        completed_at: execution.completed_at,
        continued_from_exec_id: execution.continued_from_exec_id,
        first_exec_id: execution.first_exec_id,
    }
}

/// Read the successor execution id from a `WorkflowContinuedAsNew` event in
/// `exec_id`'s recorded history, reusing the caller's already-held connection.
///
/// Deliberately does NOT call [`load_continue_as_new_successor`], which
/// acquires its own pool connection. The run-chain gather holds a connection
/// across the whole walk, so a nested acquire would self-deadlock at pool
/// size 1 (the issue #601 precedent). Codec-untransformed load: only the typed
/// `new_exec_id` field is read, never a payload. So an encrypted history's
/// codec envelopes ride along as opaque values and cannot fail the walk.
async fn continue_as_new_successor_on_conn(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<ExecutionId>> {
    let history = store::load_history_undecoded(conn, exec_id).await?;
    Ok(history.events.into_iter().find_map(|event| {
        if let WorkflowEvent::WorkflowContinuedAsNew { new_exec_id, .. } = event {
            Some(new_exec_id)
        } else {
            None
        }
    }))
}

/// Load every execution in the continue-as-new chain whose origin is
/// `head_exec_id`, shard-locally (issue #701).
///
/// Primary path (post-feature rows): one indexed query selects the origin
/// (`id = head`) plus every successor (`first_exec_id = head`). This is
/// complete for any chain written after the feature landed. For a standalone
/// never-continued run it returns just that one row.
///
/// Legacy forward-fallback (AC5): rows written before issue #701 carry no
/// back-links. So a `CONTINUED_AS_NEW` run that no gathered row continues from
/// is walked forward through its `WorkflowContinuedAsNew` events. That picks up
/// the legacy successors. Each `CONTINUED_AS_NEW` frontier run is walked at
/// most once (tracked in `walked`). So the walk is linear in chain length and
/// bounded overall by [`MAX_RUN_CHAIN_HOPS`]. A post-feature chain never
/// enters the walk: every `CONTINUED_AS_NEW` run already has an in-set
/// back-linked successor. A mid-chain missing successor is swallowed: the
/// chain is served best-effort, never a 500.
async fn gather_run_chain_rows(
    conn: &mut AsyncPgConnection,
    head_exec_id: ExecutionId,
) -> HarvestResult<Vec<autumn_harvest::run_chain::RunChainRow>> {
    let head_uuid = head_exec_id.as_uuid();
    let executions: Vec<WorkflowExecution> = harvest_workflow_executions::table
        .filter(
            harvest_workflow_executions::id
                .eq(head_uuid)
                .or(harvest_workflow_executions_ext::first_exec_id.eq(Some(head_uuid))),
        )
        .select(WorkflowExecution::as_select())
        .load(conn)
        .await
        .map_err(database_error)?;

    let mut rows: std::collections::BTreeMap<uuid::Uuid, autumn_harvest::run_chain::RunChainRow> =
        executions
            .into_iter()
            .map(|e| (e.id, run_row_from_execution(&e)))
            .collect();

    // Legacy forward-walk. Only a CONTINUED_AS_NEW run with no in-set back-linked
    // successor is a frontier candidate, and each is walked at most once.
    let mut walked: std::collections::BTreeSet<uuid::Uuid> = std::collections::BTreeSet::new();
    for _ in 0..MAX_RUN_CHAIN_HOPS {
        let next_from = rows
            .values()
            .find(|r| {
                r.state == "CONTINUED_AS_NEW"
                    && !walked.contains(&r.exec_id)
                    && !rows
                        .values()
                        .any(|other| other.continued_from_exec_id == Some(r.exec_id))
            })
            .map(|r| r.exec_id);
        let Some(from_uuid) = next_from else { break };
        walked.insert(from_uuid);

        let successor =
            continue_as_new_successor_on_conn(conn, ExecutionId::from_uuid(from_uuid)).await?;
        let Some(successor_id) = successor else {
            continue;
        };
        if rows.contains_key(&successor_id.as_uuid()) {
            continue;
        }
        match load_execution(conn, successor_id).await {
            Ok(execution) => {
                rows.insert(execution.id, run_row_from_execution(&execution));
            }
            // A retention-pruned or otherwise missing mid-chain successor is a
            // best-effort gap, not an error.
            Err(HarvestError::NotFound(_)) => {}
            Err(err) => return Err(err),
        }
    }

    Ok(rows.into_values().collect())
}

/// `GET /workflows/{id}/run-chain` (issue #701): reconstruct the ordered
/// continue-as-new run chain that `id` belongs to, from any one member. The
/// whole chain lives on one shard (a successor inherits the predecessor's
/// shard), so this is a single shard-local gather — never a cross-shard
/// fan-out. Read-only: no events are appended and no state is mutated.
pub(super) async fn get_run_chain(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
) -> Result<Json<autumn_harvest::run_chain::RunChainResponse>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;

    let queried = match load_execution(&mut conn, exec_id).await {
        Ok(execution) => execution,
        Err(HarvestError::NotFound(_)) => {
            return Err(AutumnError::not_found_msg(format!(
                "workflow execution {exec_id} not found \
                 (classic DAG runs are not on the execution path)"
            )));
        }
        Err(err) => return Err(map_error(err)),
    };

    // The chain head is the origin: a successor carries it in `first_exec_id`;
    // the origin (and any standalone run) is its own head.
    let head_exec_id = ExecutionId::from_uuid(queried.first_exec_id.unwrap_or(queried.id));

    let rows = gather_run_chain_rows(&mut conn, head_exec_id)
        .await
        .map_err(map_error)?;

    // Legacy backward reconstruction (issue #701). A pre-feature chain
    // queried from its TAIL (or a MIDDLE run) has no back-link metadata. So the
    // indexed gather above finds only the queried run, plus any legacy
    // successors reachable via its own forward CAN events, never its
    // predecessors. Fall back to `workflow_id`-scoped reconstruction only when
    // two conditions hold. The queried run carries no back-link metadata. The
    // fast gather did not already resolve a post-feature chain. A post-feature
    // origin's successors carry `first_exec_id = queried.id`, so it stays on
    // the cheap indexed path.
    let mut head_uuid = head_exec_id.as_uuid();
    let mut force_head_unknown = false;
    let mut rows = rows;
    let needs_legacy_reconstruction = queried.first_exec_id.is_none()
        && queried.continued_from_exec_id.is_none()
        && !rows.iter().any(|r| r.first_exec_id == Some(queried.id));
    if needs_legacy_reconstruction {
        match reconstruct_legacy_run_chain(&mut conn, &queried)
            .await
            .map_err(map_error)?
        {
            LegacyReconstruction::Reconstructed {
                rows: recon_rows,
                head,
            } => {
                // Merge — never shrink. Reconstruction adds any chain member
                // the indexed gather could not reach, such as the predecessors
                // of a tail query, the whole point of this fallback. The fast
                // path's forward-walked successors are kept. When
                // reconstruction finds nothing new (e.g. a head query the fast
                // path already resolved) this is a no-op. The resolved origin
                // (`head`) is never worse than the fast-path head. For a tail it
                // walks back to the true origin; otherwise it equals the
                // queried run.
                let existing: std::collections::BTreeSet<uuid::Uuid> =
                    rows.iter().map(|r| r.exec_id).collect();
                for r in recon_rows {
                    if !existing.contains(&r.exec_id) {
                        rows.push(r);
                    }
                }
                head_uuid = head;
            }
            // Too many same-workflow_id candidates to bound safely: keep the
            // fast-path rows but be honest the head cannot be confirmed.
            LegacyReconstruction::Overflowed => {
                force_head_unknown = true;
            }
        }
    }

    let mut response = autumn_harvest::run_chain::assemble_run_chain(rows, head_uuid);
    if force_head_unknown {
        response.head_unknown = true;
    }
    Ok(Json(response))
}
