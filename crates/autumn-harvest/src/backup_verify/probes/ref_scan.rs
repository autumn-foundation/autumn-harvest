//! The scan of one shard for references that another shard adjudicates.

use std::collections::{BTreeMap, BTreeSet};

use diesel_async::{AsyncPgConnection, RunQueryDsl};
use uuid::Uuid;

use crate::event::WorkflowEvent;
use crate::types::{ExecutionId, ExternalTarget};

use super::{
    EventRow, ExternalEffect, Finding, FindingClass, MAX_FINDING_SAMPLES, MAX_REFERENCE_SCAN_PAGES,
    PendingRef, RefKind,
};

/// Scan this shard's histories for references that only another shard can
/// adjudicate: awaited/terminal-recorded children and external requests.
pub(super) async fn collect_refs(
    conn: &mut AsyncPgConnection,
    shard_id: i32,
    default_shard: i32,
    limit: i64,
) -> Result<CollectedRefs, String> {
    let (scan, truncation) = scan_reference_events(conn, limit).await?;
    let workflow_id_targets = scan.workflow_id_targets.clone();
    let undecodable = (scan.undecodable_count > 0).then(|| {
            format!(
                "cross-shard reference scan could not decode {} child/external event(s);                  those references were NOT adjudicated: {}",
                scan.undecodable_count,
                scan.undecodable_samples.join(", ")
            )
        });
    Ok(CollectedRefs {
        refs: build_refs(scan, shard_id, default_shard),
        truncation,
        workflow_id_targets,
        undecodable,
    })
}

/// What one shard's reference scan produced. It holds the cross-shard
/// references to adjudicate and an optional truncation note. It also holds
/// an optional advisory for business-key-addressed requests with no
/// execution id.
pub(super) struct CollectedRefs {
    pub(super) refs: Vec<PendingRef>,
    pub(super) truncation: Option<String>,
    pub(super) workflow_id_targets: Option<Finding>,
    /// Fail-closed note when any child/external row could not be decoded.
    pub(super) undecodable: Option<String>,
}

/// The per-owning-execution reference bookkeeping one shard's history
/// asserts, before any cross-shard resolution.
#[derive(Default)]
pub(super) struct RefScan {
    /// owner -> children seen `ChildWorkflowStarted`.
    awaited: BTreeMap<Uuid, Vec<Uuid>>,
    /// owner -> children whose terminal the owner recorded.
    child_terminal: BTreeMap<Uuid, Vec<Uuid>>,
    /// owner -> external requests, each carrying the correlation id, the
    /// target execution id, and the effect a successful terminal asserts.
    requested: BTreeMap<Uuid, Vec<(Uuid, Uuid, ExternalEffect)>>,
    /// owner -> correlation ids the owner recorded as *successfully*
    /// delivered/resolved. These assert durable state on the target shard.
    delivered: BTreeMap<Uuid, Vec<Uuid>>,
    /// owner -> correlation ids the owner recorded as *failed*. A failed
    /// request applied no effect, so there is nothing to adjudicate.
    failed: BTreeMap<Uuid, Vec<Uuid>>,
    /// Advisory for business-key-addressed external requests, which carry
    /// no execution id to adjudicate.
    workflow_id_targets: Option<Finding>,
    /// Rows whose `event_data` this build could not decode. Fail-closed:
    /// an undecodable child/external event may be hiding a genuine
    /// cross-shard break, so the whole check is reported Undetermined
    /// rather than silently narrowed.
    undecodable_samples: Vec<String>,
    /// Exact count of undecodable rows (samples above are bounded).
    undecodable_count: u64,
    /// Owners whose own execution is already terminal. Their DELIVERED
    /// effects still assert target-shard state and are adjudicated; their
    /// unresolved requests are not live dependencies and are dropped.
    terminal_owners: BTreeSet<Uuid>,
}

/// Read this shard's child/external history events and fold them into a
/// [`RefScan`].
///
/// Returns the fold plus, when the scan was truncated, a note for the
/// caller to raise as `ProbeFailed`.
pub(super) async fn scan_reference_events(
    conn: &mut AsyncPgConnection,
    limit: i64,
) -> Result<(RefScan, Option<String>), String> {
    // The owner-state filter is split by event class, because the two
    // classes answer different questions.
    //
    // CHILD events: only a NON-TERMINAL owner matters. A terminal parent's
    // recorded child terminal is history, not a live dependency. Retention
    // may legitimately have collected the child. Scanning those reports
    // `child_execution_missing` (Incoherent, exit 1) on a healthy restore.
    //
    // EXTERNAL events: EVERY owner matters, terminal included. A caller
    // that recorded `ExternalSignalDelivered` asserted durable state on the
    // TARGET shard, and that assertion does not expire when the caller
    // completes. If anything a terminal caller is worse. No live caller is
    // left to re-drive the delivery, so a target restored to before it
    // waits forever. Filtering them out made that a silent exit 0.
    //
    // Terminal owners' *unresolved* requests are dropped in `build_refs`
    // (see `terminal_owners`) -- only DELIVERED effects are adjudicated
    // from them.
    //
    // The scan PAGES through complete owner groups rather than taking a
    // single `LIMIT probe_limit` slice. With a hard limit, any fleet with
    // more reference events than the probe limit reported `ProbeFailed`
    // -> `Undetermined` -> exit 2. That is a false "cannot verify" on a
    // healthy restore, with no operator override.
    //
    // Two invariants hold every page:
    //
    // (1) The cut lands on an execution BOUNDARY. The scan is ordered
    //     `(workflow_exec_id, event_id)`. So a raw `LIMIT` slices through
    //     the middle of the last execution. It keeps its
    //     `ChildWorkflowStarted` but drops the matching
    //     `ChildWorkflowCompleted`. `build_refs` then classifies that
    //     child as still-awaited rather than terminal-recorded.
    //     `resolve_refs` then reports `ChildExecutionMissing` (Incoherent,
    //     exit 1, "do not start workers"). Yet the restore is healthy:
    //     retention had simply collected the child.
    //     Dropping the partial tail and RE-FETCHING that owner from the
    //     start of the next page makes that false positive impossible
    //     without losing the group.
    //
    // (2) Anything genuinely NOT reached is still Undetermined. A clean
    //     verdict over an arbitrary prefix of a real fleet is exactly the
    //     false-clean this module exists to refuse. So both bounded exits
    //     below raise a truncation note.
    let page = limit.max(1);
    let mut rows: Vec<EventRow> = Vec::new();
    let mut cursor: Option<Uuid> = None;
    let mut truncation: Option<String> = None;
    let mut exhausted = false;

    for _ in 0..MAX_REFERENCE_SCAN_PAGES {
        // Keyset on the owner id alone: every page starts at an owner
        // boundary, so no group is ever split across two pages.
        let after = match cursor {
            Some(_) => "AND ev.workflow_exec_id > $1 ",
            None => "",
        };
        let sql = format!(
            "SELECT ev.workflow_exec_id, ev.event_data, e.state AS owner_state \
                 FROM harvest_events ev \
                 JOIN harvest_workflow_executions e ON e.id = ev.workflow_exec_id \
                 WHERE ( \
                     ev.event_type IN ( \
                       'ExternalSignalRequested', 'ExternalSignalDelivered', \
                       'ExternalSignalFailed', \
                       'ExternalCancelRequested', 'ExternalCancelDelivered', \
                       'ExternalCancelFailed', \
                       'ExternalAwaitRequested', 'ExternalAwaitResolved', \
                       'ExternalAwaitFailed') \
                     OR ( \
                       e.state IN ('RUNNING', 'PAUSED', 'SUSPENDED') \
                       AND ev.event_type IN ( \
                         'ChildWorkflowStarted', 'ChildWorkflowCompleted', \
                         'ChildWorkflowFailed')) \
                   ) \
                 {after}\
                 ORDER BY ev.workflow_exec_id, ev.event_id \
                 LIMIT {page}"
        );
        let query = diesel::sql_query(sql);
        let loaded: Vec<EventRow> = match cursor {
            Some(c) => query.bind::<diesel::sql_types::Uuid, _>(c).load(conn).await,
            None => query.load(conn).await,
        }
        .map_err(|e| format!("cross-shard reference scan failed: {e}"))?;

        if loaded.is_empty() {
            exhausted = true;
            break;
        }

        // A short page proves the shard is exhausted, so its tail group is
        // whole and must be kept.
        let last_page = i64::try_from(loaded.len()).unwrap_or(i64::MAX) < page;
        let boundary = loaded.last().map(|r| r.workflow_exec_id);
        let kept: Vec<EventRow> = if last_page {
            loaded
        } else {
            loaded
                .into_iter()
                .filter(|r| Some(r.workflow_exec_id) != boundary)
                .collect()
        };

        let kept = if kept.is_empty() {
            // One owner group filled the whole page, so no COMPLETE group
            // could be taken and the cursor cannot advance. That does not
            // yet prove the group is oversized: a group whose size is
            // exactly `page` fills the page while still being whole.
            // Re-read it alone with one extra row to tell the two apart.
            // Else every such group raises a false stall
            // (`probe_failed` -> Undetermined) on a healthy shard.
            let Some(owner) = boundary else { break };
            let Some(group) = read_owner_group(conn, owner, page).await? else {
                // Genuinely larger than a page. Stopping without a note
                // would silently skip it; looping would never terminate,
                // since the cursor still cannot advance.
                truncation = Some(format!(
                    "cross-shard reference scan stalled: execution {owner} has more \
                         than probe_limit={page} reference events, so its group could \
                         not be read whole; it and everything after it were NOT \
                         adjudicated (raise --probe-limit)"
                ));
                break;
            };
            group
        } else {
            kept
        };

        cursor = kept.last().map(|r| r.workflow_exec_id);
        rows.extend(kept);

        if last_page {
            exhausted = true;
            break;
        }
    }

    if !exhausted && truncation.is_none() {
        truncation = Some(format!(
            "cross-shard reference scan hit its page ceiling after {} events \
                 ({MAX_REFERENCE_SCAN_PAGES} pages of probe_limit={page}); the \
                 remainder was NOT adjudicated (raise --probe-limit)",
            rows.len()
        ));
    }

    Ok((fold_reference_events(rows), truncation))
}

/// Read ONE owner's reference events whole, or report that it does not fit.
///
/// Used only when a single owner filled a whole page. Reading `page + 1`
/// rows tells a group of exactly `page` events (whole, so returned) from a
/// genuinely oversized one. The oversized case returns `None`, which the
/// caller turns into a truncation note. Without it, a group whose size
/// equals the page raises a false stall on a healthy shard.
async fn read_owner_group(
    conn: &mut AsyncPgConnection,
    owner: Uuid,
    page: i64,
) -> Result<Option<Vec<EventRow>>, String> {
    let probe = page.saturating_add(1);
    let loaded: Vec<EventRow> = diesel::sql_query(format!(
        "SELECT ev.workflow_exec_id, ev.event_data, e.state AS owner_state \
             FROM harvest_events ev \
             JOIN harvest_workflow_executions e ON e.id = ev.workflow_exec_id \
             WHERE ev.workflow_exec_id = $1 \
               AND ( \
                 ev.event_type IN ( \
                   'ExternalSignalRequested', 'ExternalSignalDelivered', \
                   'ExternalSignalFailed', \
                   'ExternalCancelRequested', 'ExternalCancelDelivered', \
                   'ExternalCancelFailed', \
                   'ExternalAwaitRequested', 'ExternalAwaitResolved', \
                   'ExternalAwaitFailed') \
                 OR ( \
                   e.state IN ('RUNNING', 'PAUSED', 'SUSPENDED') \
                   AND ev.event_type IN ( \
                     'ChildWorkflowStarted', 'ChildWorkflowCompleted', \
                     'ChildWorkflowFailed')) \
               ) \
             ORDER BY ev.event_id \
             LIMIT {probe}"
    ))
    .bind::<diesel::sql_types::Uuid, _>(owner)
    .load(conn)
    .await
    .map_err(|e| format!("cross-shard reference scan failed: {e}"))?;

    Ok((i64::try_from(loaded.len()).unwrap_or(i64::MAX) <= page).then_some(loaded))
}

/// Fold one decoded child/external event into the running [`RefScan`].
///
/// Split out of `fold_reference_events` so the row loop / decode-failure
/// handling and the per-variant bookkeeping stay separately readable.
fn fold_reference_event(
    scan: &mut RefScan,
    owner: Uuid,
    event: WorkflowEvent,
    workflow_id_targets: &mut Vec<String>,
) {
    match event {
        WorkflowEvent::ChildWorkflowStarted { child_id, .. } => {
            scan.awaited
                .entry(owner)
                .or_default()
                .push(child_id.as_uuid());
        }
        WorkflowEvent::ChildWorkflowCompleted { child_id, .. }
        | WorkflowEvent::ChildWorkflowFailed { child_id, .. } => {
            scan.child_terminal
                .entry(owner)
                .or_default()
                .push(child_id.as_uuid());
        }
        WorkflowEvent::ExternalSignalRequested { .. }
        | WorkflowEvent::ExternalCancelRequested { .. }
        | WorkflowEvent::ExternalAwaitRequested { .. } => {
            fold_reference_request(scan, owner, event, workflow_id_targets);
        }
        _ => fold_reference_terminal(scan, owner, event),
    }
}

/// Fold a `*Requested` event -- the record of an effect this shard's caller
/// asked for against a target that may live on another shard.
///
/// A `WorkflowId`-addressed target (issue #751) resolves at delivery time
/// against whichever run is current. So a restored snapshot cannot
/// adjudicate it. It is collected for an advisory note instead.
fn fold_reference_request(
    scan: &mut RefScan,
    owner: Uuid,
    event: WorkflowEvent,
    workflow_id_targets: &mut Vec<String>,
) {
    match event {
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target,
            signal_name,
            idempotency_key,
            ..
        } => match target {
            ExternalTarget::ExecutionId(t) => {
                scan.requested.entry(owner).or_default().push((
                    signal_id.as_uuid(),
                    t.as_uuid(),
                    ExternalEffect::Signal {
                        name: signal_name,
                        // Mirror the engine's own normalisation: an empty
                        // key is excluded from the partial unique index, so
                        // `send_signal_idempotent` treats it as no key.
                        // Matching on it would look up a value that was
                        // never stored and report a false rollback.
                        idempotency_key: idempotency_key.filter(|k| !k.is_empty()),
                    },
                ));
            }
            ExternalTarget::WorkflowId {
                workflow_name,
                workflow_id,
            } => workflow_id_targets.push(format!(
                "signal -> {workflow_name}/{workflow_id} (from {owner})"
            )),
        },
        WorkflowEvent::ExternalCancelRequested { cancel_id, target } => match target {
            ExternalTarget::ExecutionId(t) => scan.requested.entry(owner).or_default().push((
                cancel_id.as_uuid(),
                t.as_uuid(),
                ExternalEffect::Cancel,
            )),
            ExternalTarget::WorkflowId {
                workflow_name,
                workflow_id,
            } => workflow_id_targets.push(format!(
                "cancel -> {workflow_name}/{workflow_id} (from {owner})"
            )),
        },
        WorkflowEvent::ExternalAwaitRequested { await_id, target } => {
            scan.requested.entry(owner).or_default().push((
                await_id.as_uuid(),
                target.as_uuid(),
                ExternalEffect::Await,
            ));
        }
        _ => {}
    }
}

/// Fold a terminal (`*Delivered` / `*Resolved` / `*Failed`) event -- the
/// record of what the caller believes actually happened on the target.
fn fold_reference_terminal(scan: &mut RefScan, owner: Uuid, event: WorkflowEvent) {
    match event {
        // Success terminals assert durable state on the target shard.
        WorkflowEvent::ExternalSignalDelivered { signal_id } => {
            scan.delivered
                .entry(owner)
                .or_default()
                .push(signal_id.as_uuid());
        }
        WorkflowEvent::ExternalCancelDelivered { cancel_id } => {
            scan.delivered
                .entry(owner)
                .or_default()
                .push(cancel_id.as_uuid());
        }
        WorkflowEvent::ExternalAwaitResolved { await_id, .. } => {
            scan.delivered
                .entry(owner)
                .or_default()
                .push(await_id.as_uuid());
        }
        // Failure terminals applied no effect: nothing to adjudicate.
        WorkflowEvent::ExternalSignalFailed { signal_id, .. } => {
            scan.failed
                .entry(owner)
                .or_default()
                .push(signal_id.as_uuid());
        }
        WorkflowEvent::ExternalCancelFailed { cancel_id, .. } => {
            scan.failed
                .entry(owner)
                .or_default()
                .push(cancel_id.as_uuid());
        }
        // `ExternalAwaitFailed` is NOT uniformly a failure terminal: it is
        // also the channel through which a NON-`COMPLETED` terminal outcome
        // is RESOLVED (`execution.rs::read_external_await_outcome` ->
        // `ExternalAwaitOutcome::Terminal` -> `worker.rs`/`timeout.rs`). Those
        // reason codes assert that the target reached a chain-head terminal,
        // exactly like `ExternalAwaitResolved`. So a target restored to
        // before that terminal is a genuine rollback. Only the TRANSPORT
        // codes assert nothing about the target's state.
        WorkflowEvent::ExternalAwaitFailed {
            await_id,
            reason_code,
            ..
        } => {
            let bucket = if is_await_transport_failure(&reason_code) {
                &mut scan.failed
            } else {
                &mut scan.delivered
            };
            bucket.entry(owner).or_default().push(await_id.as_uuid());
        }
        _ => {}
    }
}

/// Is this `ExternalAwaitFailed` reason code a TRANSPORT failure (the await
/// never observed a target terminal), rather than a resolved non-`COMPLETED`
/// terminal outcome?
///
/// The engine emits exactly two transport codes:
///
/// - `target_unknown`: the grace window elapsed with no target row
///   (`timeout.rs`).
/// - `self_await`: rejected inline and never persisted. It is matched here
///   so a future persisted form cannot be mis-adjudicated.
///
/// Everything else (`target_failed` / `target_cancelled` /
/// `target_timed_out` / `target_terminated`) asserts the target shard state.
///
/// The match is deliberately an ALLOWLIST of transport codes, not of
/// outcome codes. An unrecognised future reason code then falls into the
/// adjudicated bucket. There the worst case is a reported finding an
/// operator can dismiss, never a silently skipped check.
pub(in crate::backup_verify) fn is_await_transport_failure(reason_code: &str) -> bool {
    matches!(reason_code, "target_unknown" | "self_await")
}

/// Fold decoded child/external events into a [`RefScan`].
///
/// Split out of `scan_reference_events` so the SQL/truncation half and the
/// event-decoding half stay separately readable.
pub(super) fn fold_reference_events(rows: Vec<EventRow>) -> RefScan {
    let mut scan = RefScan::default();
    // `ExternalTarget::WorkflowId` requests resolve by business key at
    // delivery time, not by a fixed execution id. This check has no row to
    // look up, so they are deliberately not tracked here.
    let mut workflow_id_targets: Vec<String> = Vec::new();

    for row in rows {
        let event = match serde_json::from_value::<WorkflowEvent>(row.event_data) {
            Ok(event) => event,
            Err(e) => {
                // FAIL CLOSED. A malformed, legacy or newer-version payload
                // on a child/external row may be the very reference that
                // exposes a missing target. Dropping it can turn an
                // incoherent restore into a resumable verdict. The replay
                // sample is not a backstop here. The shipped CLI links no
                // handlers, so it replays nothing. An embedded replayer
                // samples only a bounded subset.
                if scan.undecodable_samples.len() < MAX_FINDING_SAMPLES {
                    scan.undecodable_samples
                        .push(format!("{}: {e}", row.workflow_exec_id));
                }
                scan.undecodable_count += 1;
                continue;
            }
        };
        let owner = row.workflow_exec_id;
        if crate::erase::is_terminal_state(&row.owner_state) {
            scan.terminal_owners.insert(owner);
        }
        fold_reference_event(&mut scan, owner, event, &mut workflow_id_targets);
    }
    // A business-key-addressed request (#751) resolves at delivery time. It
    // has no fixed execution id to look up, so it cannot be adjudicated.
    // Every other unadjudicable case in this module gets an advisory
    // (`UninspectedShardReference`, `ReplaySkippedNoHandler`). Silently
    // discarding these makes the one blind spot with no signal at all.
    if !workflow_id_targets.is_empty() {
        let n = workflow_id_targets.len() as u64;
        scan.workflow_id_targets = Some(Finding::new(
            FindingClass::WorkflowIdTargetUnchecked,
            None,
            n,
            workflow_id_targets,
        ));
    }
    scan
}

/// Turn a shard-local [`RefScan`] into the cross-shard references that still
/// need adjudication. Each is a started child with no recorded terminal, a
/// recorded child terminal, or an unresolved external request.
fn build_refs(scan: RefScan, shard_id: i32, default_shard: i32) -> Vec<PendingRef> {
    let RefScan {
        awaited,
        child_terminal,
        requested,
        delivered,
        failed,
        workflow_id_targets: _,
        undecodable_samples: _,
        undecodable_count: _,
        terminal_owners,
    } = scan;

    let mut out = Vec::new();
    for (owner, children) in &awaited {
        let terminals = child_terminal.get(owner).cloned().unwrap_or_default();
        for child in children {
            let kind = if terminals.contains(child) {
                RefKind::ChildTerminalRecorded
            } else {
                RefKind::AwaitedChild
            };
            out.push(PendingRef {
                kind,
                owner_shard: owning_shard(*child, default_shard),
                target: *child,
                source_exec: *owner,
                source_shard: shard_id,
            });
        }
    }
    for (owner, reqs) in &requested {
        let ok = delivered.get(owner).cloned().unwrap_or_default();
        let bad = failed.get(owner).cloned().unwrap_or_default();
        for (corr, target, effect) in reqs {
            // A *failed* terminal applied nothing to the target, so there
            // is no effect to verify and no live request to chase.
            if bad.contains(corr) {
                continue;
            }
            // A *delivered* terminal is not "done with". It asserts the
            // target shard's durable state. A target restored to an earlier
            // point can silently contradict it. Adjudicate it rather than
            // dropping it.
            let kind = if ok.contains(corr) {
                RefKind::ExternalEffectDelivered(effect.clone())
            } else if terminal_owners.contains(owner) {
                // The owner is already terminal, so an UNRESOLVED request
                // is not a live dependency. Nothing still waits on it, and
                // retention may since have collected the target. Reporting
                // it as `external_target_missing` is a false Incoherent on
                // a healthy restore. Its DELIVERED siblings above are still
                // adjudicated.
                continue;
            } else {
                RefKind::ExternalTarget
            };
            out.push(PendingRef {
                kind,
                owner_shard: owning_shard(*target, default_shard),
                target: *target,
                source_exec: *owner,
                source_shard: shard_id,
            });
        }
    }
    out
}

/// Decode the owning shard from an execution id, falling back to
/// `default_shard` for the `UNENCODED` (pre-sharding) sentinel.
///
/// Mirrors `ShardRouter::shard_for_execution` and
/// `ShardedDbPool::pool_for_execution`. Both resolve the sentinel to the
/// fleet's configured default shard, not to the OBSERVING shard (as this
/// used to). Those two differ whenever the reference is a legacy id and
/// the observing shard is not the default (issue #1205).
pub(super) fn owning_shard(id: Uuid, default_shard: i32) -> i32 {
    let shard = ExecutionId::from_uuid(id).shard();
    if shard.is_unencoded() {
        default_shard
    } else {
        shard.as_i32()
    }
}
