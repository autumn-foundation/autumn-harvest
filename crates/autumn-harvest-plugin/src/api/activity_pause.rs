//! Activity pause, resume and catalog routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::list_query::observe_shards;
use super::parsing::truncate_operator_reason;
use super::queue_pause::{
    HeldHoldGroup, HoldGroupFold, QueuePauseAuditCtx, QueuePauseTargets, ReleasedHoldGroup,
    ReleasedHoldKey, group_held_holds, held_holds_audit_reason, queue_pause_attach_partial,
    queue_pause_partial_status, released_holds_audit_reason,
};
use super::state::{HarvestApiRuntime, HarvestApiState};
use crate::shard_fanout::{self, FanoutRows, collect_fanout_rows};
use autumn_harvest::audit::{
    self, OP_ACTIVITY_PAUSE, OP_ACTIVITY_RESUME, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_ACTIVITY,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde_json::Value;

// ── Per-activity-type pause / resume (issue #807) ────────────────────────────
//
// The queue-pause sibling (#619) is the direct prior art for every helper in
// this block. The shapes are deliberately identical, one granularity down. They
// share the fleet-wide fan-out and the per-shard loop that collects rather than
// aborts. They share the 207 partial-application contract, the earliest-hold /
// longest-hold provenance rules and the audited-rejection path. A genuinely
// feature-neutral helper is REUSED, not copied. See
// `queue_pause_partial_status`, `queue_pause_attach_partial`,
// `HoldGroupFold`/`ReleasedHoldGroup` and `released_holds_audit_reason`. So the
// two features can never drift on the parts an operator reads.
//
// The one structural difference is the read side. A queue is visible only
// through its pause row. An activity **type** has a registered catalogue, so
// the registry drives `GET /activities`, and the pause table is a
// cross-reference. See `merge_activity_catalog_rows`.

/// Body of `POST /activities/{activity_name}/pause` — entirely optional.
///
/// The queue-pause sibling *requires* a reason. Here both fields are optional,
/// and a bare `POST` with no body at all is a valid fleet-wide hold. During an
/// incident the operator's first move is to stop the bleeding. A `400` for a
/// missing reason would put paperwork ahead of containment. The reason still
/// has a durable home. It defaults to [`DEFAULT_ACTIVITY_PAUSE_REASON`], so the
/// read API, the CLI and the audit row always have *something* to show. The
/// row is never `NULL`.
///
/// `deny_unknown_fields` for the reason the queue sibling documents: a field
/// this route silently ignores is a field an operator believes took effect.
/// A typo'd `{"reasons": "..."}` must be a `400`, not an unexplained hold.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PauseActivityRequest {
    /// Human-readable reason for the hold, surfaced on the read API and in the
    /// audit trail. Defaults to [`DEFAULT_ACTIVITY_PAUSE_REASON`].
    #[serde(default)]
    pub reason: Option<String>,
    /// Operator identity to record as `paused_by`.
    ///
    /// This is a **label**, not authentication. It lets an automation
    /// ("oncall-bot") attribute a hold to the human it acted for. The durable
    /// audit row always carries the *authenticated* actor from the request
    /// headers. It records the on-behalf-of relationship when the two differ,
    /// so a body field can never rewrite the security trail. Defaults to the
    /// authenticated actor.
    #[serde(default)]
    pub actor: Option<String>,
}

/// Body of `POST /activities/{activity_name}/resume` — must be empty or `{}`.
///
/// A resume records no provenance of its own: it `DELETE`s the pause row, so
/// there is no column an `actor` field could set. Rather than accept a field
/// that would be silently dropped, the struct carries none and
/// `deny_unknown_fields` turns one into an audited `400`. The audit row's actor
/// comes from the authenticated request, exactly as it does for pause.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeActivityRequest {}

/// Reason stored when an operator pauses without supplying one.
///
/// A pause row's `reason` is `NOT NULL`. It is the only durable record of *why*
/// dispatch is held, and the resume deletes the row. So the optional-body
/// contract above needs a default, not an empty string. "(no reason given)"
/// tells the next operator that nobody typed one. `""` would read as a
/// rendering bug.
const DEFAULT_ACTIVITY_PAUSE_REASON: &str = "operator pause (no reason given)";

/// Resolve every shard an activity pause/resume must touch, plus any shard the
/// router knows about that this process has no pool for.
///
/// Always fleet-wide. Issue #807's contract is that a hold "applies on every
/// shard and every worker". The queue sibling exposes a `shard_id` scope. Here
/// there is no per-shard variant to resolve and no `unknown shard_id`
/// rejection. The core still carries a `scope_shard_id` column, which a future
/// scoped surface or the CLI can write. So the read and mutation responses
/// report it verbatim. This route always writes `NULL`.
///
/// The expected-shard set comes from [`shard_fanout::expected_shards`], not the
/// local pool map. The router may know a shard that this process has no pool
/// for yet, during a shard-add rollout. Such a shard must be *reported*, never
/// silently omitted. Omitting it would let a hold return an unqualified success
/// while that shard kept dispatching into the outage.
fn activity_pause_target_pools(
    api_state: &HarvestApiState,
) -> Result<QueuePauseTargets, AutumnError> {
    if api_state.storage_pool().is_err() {
        return Err(AutumnError::service_unavailable_msg(
            "harvest storage pool is not configured",
        ));
    }
    let pools = shard_fanout::pools_by_shard(api_state);
    let expected = shard_fanout::expected_shards(api_state, &pools);
    let mut targets = Vec::new();
    let mut unreachable = Vec::new();
    for shard in expected {
        if let Some(pool) = pools.get(&shard) {
            targets.push((shard, pool.clone()));
        } else {
            unreachable.push(shard);
        }
    }
    Ok((targets, unreachable))
}

/// Audit a rejected activity pause/resume and turn the error into a response.
///
/// Every rejection path is audited. A refused attempt on a fleet-wide dispatch
/// kill switch is what an incident review needs to see. Without the row, a
/// mistyped activity name during an outage leaves no trace.
async fn reject_activity_pause(
    api_state: &HarvestApiState,
    audit: &QueuePauseAuditCtx,
    operation: &'static str,
    route: &'static str,
    activity_name: &str,
    status_error: AutumnError,
    summary: &str,
) -> axum::response::Response {
    let (actor, source, request_id) = audit;
    // A rejection happens before any shard target is resolved, so it writes to
    // the first shard pool it can reach (the queue sibling's
    // `write_queue_pause_rejection_audit` shape).
    let pools: Vec<_> = shard_fanout::pools_by_shard(api_state)
        .into_iter()
        .collect();
    write_activity_pause_audit(
        &pools,
        actor,
        source,
        request_id.as_deref(),
        operation,
        route,
        activity_name,
        STATUS_FAILED,
        Some(summary),
    )
    .await;
    status_error.into_response()
}

/// Validate the activity name and resolve the target shards for a
/// pause/resume.
///
/// On rejection the audit row is written here and a ready-to-send response is
/// returned in `Err`, so both handlers share one rejection contract. The
/// returned `Vec<String>` seeds the per-shard failure list with any shard the
/// router knows about but this process cannot reach.
///
/// The name is validated but **not** required to be registered on this node.
/// A management API process need not register every activity the fleet runs.
/// A heterogeneous deployment is the norm. A 404 on an unregistered name would
/// make a remote activity unpausable during the outage the operator contains.
/// The read side closes the resulting typo hazard: `GET /activities` surfaces a
/// paused-but-unregistered activity with `registered: false` rather than
/// dropping it (see [`merge_activity_catalog_rows`]).
#[allow(clippy::result_large_err)]
async fn prepare_activity_pause_targets(
    api_state: &HarvestApiState,
    audit: &QueuePauseAuditCtx,
    activity_name: &str,
    operation: &'static str,
    route: &'static str,
) -> Result<
    (
        String,
        Vec<(i32, ::autumn_harvest::worker::DbPool)>,
        Vec<String>,
    ),
    axum::response::Response,
> {
    let canonical = match ::autumn_harvest::activity_pause::validate_activity_name(activity_name) {
        Ok(canonical) => canonical,
        Err(error) => {
            let summary = error.to_string();
            return Err(reject_activity_pause(
                api_state,
                audit,
                operation,
                route,
                activity_name,
                map_error(error),
                &summary,
            )
            .await);
        }
    };
    let (targets, unreachable) = match activity_pause_target_pools(api_state) {
        Ok(resolved) => resolved,
        Err(error) => {
            let summary = format!("{error:?}");
            return Err(reject_activity_pause(
                api_state,
                audit,
                operation,
                route,
                activity_name,
                error,
                &summary,
            )
            .await);
        }
    };
    let failures = unreachable
        .iter()
        .map(|shard| format!("shard {shard}: known to the router but has no pool in this process"))
        .collect();
    Ok((canonical, targets, failures))
}

/// Best-effort audit row for an activity pause/resume.
///
/// Written on the first reachable target shard. The operation is a fleet-wide
/// control, so one row per request (not per shard) is the honest record.
/// Mirrors [`write_queue_pause_audit`]. It is a separate function only because
/// the target type differs ([`TARGET_ACTIVITY`] vs [`TARGET_QUEUE`]) and that
/// helper is already at its argument limit.
///
/// `shard_id` is always `None`: this route is fleet-wide by construction, so
/// there is no single shard the record belongs to.
#[allow(clippy::too_many_arguments)]
async fn write_activity_pause_audit(
    targets: &[(i32, ::autumn_harvest::worker::DbPool)],
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    operation: &str,
    route: &'static str,
    activity_name: &str,
    status: &str,
    error_summary: Option<&str>,
) {
    for (_, pool) in targets {
        if let Ok(mut conn) = acquire_conn(pool).await {
            let ar = NewAuditRecord {
                actor,
                operation,
                target_type: TARGET_ACTIVITY,
                target_id: Some(activity_name),
                route_or_command: route,
                request_id,
                idempotency_key: None,
                status,
                error_summary,
                shard_id: None,
                source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return;
        }
    }
}

/// Emit the issue #807 pause/resume counter, best-effort.
///
/// `changed_state` implements [`METRIC_ACTIVITY_PAUSE_ACTIONS`]'s documented
/// emission contract: count only when the action genuinely flipped the hold,
/// gating on `newly_paused` / `newly_resumed`. Both mutations are idempotent by
/// design, so an operator retry after a lost response must not read as a second
/// hold. On a fleet-wide fan-out "genuinely flipped" means *any* shard flipped,
/// which is exactly what the response's own `newly_*` field reports.
///
/// Telemetry must never decide whether an outage can be contained. A runtime
/// that is not installed yet (the boot window) is skipped silently, so the hold
/// never fails on it. The audit write above takes the same posture.
///
/// [`METRIC_ACTIVITY_PAUSE_ACTIONS`]: ::autumn_harvest::telemetry::METRIC_ACTIVITY_PAUSE_ACTIONS
fn record_activity_pause_metric(
    api_state: &HarvestApiState,
    activity_name: &str,
    action: ::autumn_harvest::telemetry::ActivityPauseAction,
    changed_state: bool,
) {
    if !changed_state {
        return;
    }
    if let Ok(runtime) = api_state.runtime() {
        // Bucket an UNREGISTERED name to the sentinel before it becomes a metric
        // label. The pause routes accept unregistered names on purpose. An
        // operator must be able to pre-pause an activity before its fleet rolls
        // out, and a paused-but-unregistered hold must stay inspectable. So the
        // raw name is caller-controlled free text. It is bounded in length, but
        // not in CARDINALITY, which is what ADR-0001 §7 forbids. A remediation
        // script templating a tenant id into the name would otherwise mint one
        // permanent series per tenant. Same fix as the #684 update-name label.
        // The durable row and the read API keep the raw name.
        let label = if runtime.registry.activities.contains_key(activity_name) {
            activity_name
        } else {
            ::autumn_harvest::telemetry::UNREGISTERED_ACTIVITY_NAME
        };
        runtime
            .registry
            .telemetry()
            .metrics
            .record_activity_pause_action(label, action);
    }
}

/// The fleet-wide roll-up of an activity pause applied shard by shard.
struct ActivityPauseApplication {
    /// True when at least one shard transitioned from dispatching to held.
    newly_paused: bool,
    /// Held tasks summed across every shard the hold reached.
    held_task_count: i64,
    /// Every shard that applied the hold, with its own effective row.
    ///
    /// Kept per-shard rather than collapsed to the first success. A re-pause
    /// preserves each shard's ORIGINAL provenance, so a request over a
    /// pre-existing hold leaves the shards disagreeing. One shard's reason,
    /// actor and timestamp on the fleet-wide `held_task_count` would then be
    /// untrue for the rest of the fleet.
    per_shard: Vec<(i32, ::autumn_harvest::activity_pause::ActivityPauseOutcome)>,
}

/// Apply the hold on every target shard.
///
/// A per-shard error goes to `failures` rather than aborting. One unreachable
/// shard must not stop the others from being held.
async fn apply_activity_pause_across_shards(
    targets: &[(i32, ::autumn_harvest::worker::DbPool)],
    canonical_activity: &str,
    reason: &str,
    paused_by: &str,
    failures: &mut Vec<String>,
) -> ActivityPauseApplication {
    let mut applied = ActivityPauseApplication {
        newly_paused: false,
        held_task_count: 0,
        per_shard: Vec::new(),
    };
    for (shard_id, pool) in targets {
        let mut conn = match acquire_conn(pool).await {
            Ok(conn) => conn,
            Err(error) => {
                failures.push(format!("shard {shard_id}: {error}"));
                continue;
            }
        };
        match ::autumn_harvest::activity_pause::pause_activity(
            &mut conn,
            canonical_activity,
            reason,
            paused_by,
            // Always fleet-wide — see `activity_pause_target_pools`.
            None,
        )
        .await
        {
            Ok(outcome) => {
                applied.newly_paused |= outcome.newly_paused;
                applied.held_task_count += outcome.held_task_count;
                applied.per_shard.push((*shard_id, outcome));
            }
            Err(error) => failures.push(format!("shard {shard_id}: {error}")),
        }
    }
    applied
}

/// The cross-shard provenance summary of an activity pause, plus each shard's
/// own row.
pub(super) struct ActivityPauseProvenance<'a> {
    /// The earliest hold — the deterministic top-level summary.
    effective: &'a ::autumn_harvest::activity_pause::ActivityPauseOutcome,
    /// False when the shards disagree on `(reason, paused_by, scope_shard_id)`.
    uniform: bool,
    /// Per-shard detail, so a divergent hold loses nothing.
    shards: Vec<Value>,
    /// Every hold in effect, deduplicated by `(reason, operator)` and ordered
    /// earliest first — see [`PauseProvenance::held_groups`].
    pub(super) held_groups: Vec<HeldHoldGroup>,
}

/// Summarise a fleet-wide activity pause without discarding any shard's
/// provenance.
///
/// The top-level summary is the **earliest** hold, tie-broken by shard id.
/// [`merge_activity_catalog_rows`] uses the same rule, so the mutation response
/// and the read endpoints never tell an operator two stories about one hold.
/// `uniform` compares `(reason, paused_by, scope_shard_id)` and deliberately
/// **not** `paused_at`. Each shard stamps its own `NOW()`, so including it
/// would flag almost every healthy fleet-wide hold as divergent.
///
/// Returns `None` only when every target shard failed.
pub(super) fn summarise_activity_pause_provenance(
    per_shard: &[(i32, ::autumn_harvest::activity_pause::ActivityPauseOutcome)],
) -> Option<ActivityPauseProvenance<'_>> {
    let (_, effective) = per_shard
        .iter()
        .min_by_key(|(shard_id, outcome)| (outcome.paused_at, *shard_id))?;
    let uniform = per_shard.iter().all(|(_, outcome)| {
        outcome.reason == effective.reason
            && outcome.paused_by == effective.paused_by
            && outcome.scope_shard_id == effective.scope_shard_id
    });
    let shards = per_shard
        .iter()
        .map(|(shard_id, outcome)| {
            serde_json::json!({
                "shard_id": shard_id,
                "newly_paused": outcome.newly_paused,
                "reason": outcome.reason,
                "paused_by": outcome.paused_by,
                "paused_at": outcome.paused_at,
                "scope_shard_id": outcome.scope_shard_id,
                "held_task_count": outcome.held_task_count,
            })
        })
        .collect();
    let held_groups = group_held_holds(per_shard.iter().map(|(shard_id, o)| {
        (
            *shard_id,
            o.reason.as_str(),
            o.paused_by.as_str(),
            o.paused_at,
        )
    }));
    Some(ActivityPauseProvenance {
        effective,
        uniform,
        shards,
        held_groups,
    })
}

/// The fleet-wide roll-up of an activity resume applied shard by shard.
struct ActivityResumeApplication {
    /// True when at least one shard actually released a hold.
    newly_resumed: bool,
    /// Tasks credited their held time back, summed across shards.
    released_task_count: i64,
    /// The longest hold released, in seconds.
    paused_duration_secs: i64,
    /// Every shard that completed, with the provenance it released.
    ///
    /// Per-shard rather than first-success: the resume DELETEs the pause rows,
    /// so anything dropped here is gone for good.
    per_shard: Vec<(i32, ::autumn_harvest::activity_pause::ActivityResumeOutcome)>,
    /// True when at least one shard completed without error.
    any_ok: bool,
}

/// Release the hold on every target shard, appending any per-shard error to
/// `failures` rather than aborting.
async fn apply_activity_resume_across_shards(
    targets: &[(i32, ::autumn_harvest::worker::DbPool)],
    canonical_activity: &str,
    failures: &mut Vec<String>,
) -> ActivityResumeApplication {
    let mut applied = ActivityResumeApplication {
        newly_resumed: false,
        released_task_count: 0,
        paused_duration_secs: 0,
        per_shard: Vec::new(),
        any_ok: false,
    };
    for (shard_id, pool) in targets {
        let mut conn = match acquire_conn(pool).await {
            Ok(conn) => conn,
            Err(error) => {
                failures.push(format!("shard {shard_id}: {error}"));
                continue;
            }
        };
        match ::autumn_harvest::activity_pause::resume_activity(&mut conn, canonical_activity).await
        {
            Ok(outcome) => {
                applied.any_ok = true;
                applied.newly_resumed |= outcome.newly_resumed;
                applied.released_task_count += outcome.released_task_count;
                applied.paused_duration_secs = applied
                    .paused_duration_secs
                    .max(outcome.paused_duration_secs);
                applied.per_shard.push((*shard_id, outcome));
            }
            Err(error) => failures.push(format!("shard {shard_id}: {error}")),
        }
    }
    applied
}

/// The cross-shard provenance summary of an activity resume, plus each shard's
/// own row.
struct ActivityResumeProvenance {
    /// Reason of the longest-held released hold.
    released_reason: Option<String>,
    /// Operator who placed that same hold.
    released_paused_by: Option<String>,
    /// Every released hold, deduplicated by `(reason, operator)` and ordered
    /// longest-held first.
    ///
    /// The pause rows are already deleted by the time this exists. So this, not
    /// the transient [`Self::shards`] response array, is what the durable audit
    /// row must carry. Reuses the queue sibling's
    /// [`ReleasedHoldGroup`]/[`HoldGroupFold`] so the two features render an
    /// identical audit line for an identical situation.
    released_groups: Vec<ReleasedHoldGroup>,
    /// Per-shard detail for the HTTP response.
    shards: Vec<Value>,
}

impl ActivityResumeProvenance {
    /// False when the shards that actually released disagree on
    /// `(released_reason, released_paused_by)`.
    ///
    /// Derived from the grouping rather than computed separately, so the flag
    /// and the audit rendering can never disagree about what "uniform" means.
    /// A fleet-wide no-op releases nothing and is trivially uniform.
    const fn uniform(&self) -> bool {
        self.released_groups.len() <= 1
    }
}

/// Summarise a fleet-wide activity resume without discarding any shard's
/// provenance.
///
/// The top-level reason/operator come from the **longest** hold released,
/// tie-broken by shard id. That is the shard the `paused_duration_secs`
/// maximum describes, so the duration and its story come from one shard.
///
/// Only shards that released a hold carry provenance. A shard that was not
/// paused returns `None`, so the summary and the grouping consider just those.
fn summarise_activity_resume_provenance(
    per_shard: &[(i32, ::autumn_harvest::activity_pause::ActivityResumeOutcome)],
) -> ActivityResumeProvenance {
    let mut grouped: std::collections::BTreeMap<ReleasedHoldKey, HoldGroupFold> =
        std::collections::BTreeMap::new();
    for (shard_id, outcome) in per_shard {
        let Some(reason) = outcome.released_reason.as_ref() else {
            continue;
        };
        let fold = grouped
            .entry((reason.clone(), outcome.released_paused_by.clone()))
            .or_insert_with(HoldGroupFold::new);
        fold.observe(*shard_id, outcome.paused_duration_secs);
    }
    let mut released_groups: Vec<ReleasedHoldGroup> = grouped
        .into_iter()
        .map(|(key, fold)| fold.finish(key))
        .collect();
    released_groups
        .sort_by_key(|group| (std::cmp::Reverse(group.anchor_secs), group.anchor_shard_id));
    let shards = per_shard
        .iter()
        .map(|(shard_id, outcome)| {
            serde_json::json!({
                "shard_id": shard_id,
                "newly_resumed": outcome.newly_resumed,
                "released_task_count": outcome.released_task_count,
                "paused_duration_secs": outcome.paused_duration_secs,
                "released_reason": outcome.released_reason,
                "released_paused_by": outcome.released_paused_by,
            })
        })
        .collect();
    ActivityResumeProvenance {
        // `.as_slice()` and not `Vec::first`: diesel's `QueryDsl::first` is in
        // scope here and shadows the inherent slice method on `Vec`.
        released_reason: released_groups
            .as_slice()
            .first()
            .map(|group| group.reason.clone()),
        released_paused_by: released_groups
            .as_slice()
            .first()
            .and_then(|group| group.paused_by.clone()),
        released_groups,
        shards,
    }
}

/// Resolve the operator LABEL stored on the pause row, and the audit note that
/// records an on-behalf-of relationship.
///
/// The label is body-supplied when present. The audit row always carries the
/// AUTHENTICATED actor and names the relationship when the two differ. So a
/// body field can never rewrite the security trail. A blank or whitespace-only
/// label falls back to the actor rather than storing `""`.
fn resolve_pause_operator_label(requested: Option<&str>, actor: &str) -> (String, Option<String>) {
    let paused_by = requested
        .map(str::trim)
        .filter(|label| !label.is_empty())
        .map_or_else(|| actor.to_string(), truncate_operator_reason);
    let on_behalf_of = (paused_by != actor).then(|| format!("on behalf of: {paused_by}"));
    (paused_by, on_behalf_of)
}

/// `POST /activities/{activity_name}/pause` — hold dispatch for one activity
/// type, fleet-wide (issue #807).
///
/// Held tasks stay `PENDING`: a pause never fails, retries, or dead-letters
/// work, and never aborts an already-`RUNNING` activity. Idempotent —
/// re-pausing an already-paused type is a `200` no-op that preserves the
/// original reason and operator (`newly_paused: false`).
pub(super) async fn pause_activity_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(activity_name): Path<String>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    const ROUTE: &str = "POST /activities/{activity_name}/pause";
    let audit = audit_context(&headers, &api_state);

    let request = match parse_activity_pause_request(
        &api_state,
        &audit,
        &activity_name,
        &body,
        ROUTE,
    )
    .await
    {
        Ok(request) => request,
        Err(response) => return response,
    };
    let reason = resolve_activity_pause_reason(request.reason.as_deref());

    let (canonical_activity, targets, mut failures) =
        match prepare_activity_pause_targets_checked(&api_state, &audit, &activity_name, ROUTE)
            .await
        {
            Ok(prepared) => prepared,
            Err(response) => return response,
        };

    let (actor, source, request_id) = audit;

    let (paused_by, on_behalf_of) = resolve_pause_operator_label(request.actor.as_deref(), &actor);

    let ActivityPauseApplication {
        newly_paused,
        held_task_count,
        per_shard,
    } = apply_activity_pause_across_shards(
        &targets,
        &canonical_activity,
        &reason,
        &paused_by,
        &mut failures,
    )
    .await;

    let Some(provenance) = summarise_activity_pause_provenance(&per_shard) else {
        // Every target shard failed: report it rather than claiming a hold that
        // is not in effect anywhere.
        let summary = failures.join("; ");
        write_activity_pause_audit(
            &targets,
            &actor,
            &source,
            request_id.as_deref(),
            OP_ACTIVITY_PAUSE,
            ROUTE,
            &canonical_activity,
            STATUS_FAILED,
            activity_pause_audit_context(Some(&reason), on_behalf_of.as_deref(), Some(&summary))
                .as_deref(),
        )
        .await;
        return AutumnError::internal_server_error_msg(format!("activity pause failed: {summary}"))
            .into_response();
    };

    let partial = (!failures.is_empty()).then(|| failures.join("; "));
    // Carry the reason into the audit row: the pause row that holds it is
    // deleted on resume, so this is its only permanent home. It is the
    // EFFECTIVE provenance, not the request's. `pause_activity` preserves each
    // shard's original row on an idempotent re-pause. Echoing the request would
    // record a reason in effect on no shard at all (issue #807 review).
    // `on_behalf_of` stays request-scoped by contrast. It records what THIS
    // caller claimed, a security fact about the request, not the hold.
    let audit_context = activity_pause_audit_context(
        held_holds_audit_reason(&provenance.held_groups).as_deref(),
        on_behalf_of.as_deref(),
        partial.as_deref(),
    );
    write_activity_pause_audit(
        &targets,
        &actor,
        &source,
        request_id.as_deref(),
        OP_ACTIVITY_PAUSE,
        ROUTE,
        &canonical_activity,
        if partial.is_some() {
            STATUS_FAILED
        } else {
            STATUS_SUCCEEDED
        },
        audit_context.as_deref(),
    )
    .await;
    record_activity_pause_metric(
        &api_state,
        &canonical_activity,
        ::autumn_harvest::telemetry::ActivityPauseAction::Pause,
        newly_paused,
    );

    activity_pause_response(
        &canonical_activity,
        newly_paused,
        held_task_count,
        &provenance,
        partial,
    )
}

/// Parse the optional `POST /activities/{activity_name}/pause` body.
///
/// An absent body is the documented fleet-wide default, not an error. A body
/// that is present but malformed is an audited `400`. That includes one with an
/// unknown field (see [`PauseActivityRequest`]). This matches the queue
/// sibling's `parse_pause_request` contract: on rejection the audit row is
/// written here and a ready-to-send response is returned in `Err`.
#[allow(clippy::result_large_err)]
async fn parse_activity_pause_request(
    api_state: &HarvestApiState,
    audit: &QueuePauseAuditCtx,
    activity_name: &str,
    body: &axum::body::Bytes,
    route: &'static str,
) -> Result<PauseActivityRequest, axum::response::Response> {
    if body.is_empty() {
        return Ok(PauseActivityRequest::default());
    }
    match serde_json::from_slice(body) {
        Ok(request) => Ok(request),
        Err(error) => {
            let summary = format!("invalid request body: {error}");
            Err(reject_activity_pause(
                api_state,
                audit,
                OP_ACTIVITY_PAUSE,
                route,
                activity_name,
                AutumnError::bad_request_msg(summary.clone()),
                &summary,
            )
            .await)
        }
    }
}

/// Resolve the durable pause reason from the optional body field.
///
/// Trims **before** truncating, so the value checked for emptiness IS the
/// value stored. Leading whitespace then cannot eat the operator's words out of
/// the 500-character budget. A missing or whitespace-only reason falls back to
/// [`DEFAULT_ACTIVITY_PAUSE_REASON`]. Storing `""` would read as a rendering
/// bug on every surface that shows it.
fn resolve_activity_pause_reason(reason: Option<&str>) -> String {
    reason
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .map_or_else(
            || DEFAULT_ACTIVITY_PAUSE_REASON.to_string(),
            truncate_operator_reason,
        )
}

/// Build the `POST /activities/{activity_name}/pause` response body.
///
/// Split out of the handler so the handler stays under the line cap, as
/// `resume_queue_response` does for its sibling.
fn activity_pause_response(
    canonical_activity: &str,
    newly_paused: bool,
    held_task_count: i64,
    provenance: &ActivityPauseProvenance<'_>,
    partial: Option<String>,
) -> axum::response::Response {
    // `queue_pause_partial_status` / `queue_pause_attach_partial` are reused
    // verbatim from the queue sibling — the partial-application contract is
    // identical, so sharing them keeps the two features from drifting.
    let (status_code, ok, status) = queue_pause_partial_status(partial.as_deref());
    let mut payload = serde_json::json!({
        "ok": ok,
        "status": status,
        "activity_name": canonical_activity,
        "newly_paused": newly_paused,
        // The EFFECTIVE provenance, not the request's. And the EARLIEST hold,
        // not whichever shard the fan-out reached first. `pause_activity`
        // preserves each shard's original row on an idempotent re-pause. Echoing
        // the request would pair one story with a fleet-wide `held_task_count`
        // that is untrue for other shards.
        "reason": provenance.effective.reason,
        "paused_by": provenance.effective.paused_by,
        "paused_at": provenance.effective.paused_at,
        "scope_shard_id": provenance.effective.scope_shard_id,
        "held_task_count": held_task_count,
        "provenance_uniform": provenance.uniform,
        "shards": provenance.shards,
    });
    queue_pause_attach_partial(&mut payload, partial);
    (status_code, Json(payload)).into_response()
}

/// Build the durable audit `error_summary` for an activity pause/resume.
///
/// The pause row holds the reason only while the hold is in effect. A resume
/// `DELETE`s it. Without this, the audit trail could say who paused an activity
/// but never *why*, the question a post-incident review asks.
/// `harvest_audit_log` has no metadata column. So the reason, the on-behalf-of
/// label and any partial-failure text go in the one free-text field the record
/// has. Each contribution is labelled so they stay distinguishable.
///
/// `error_summary` is therefore non-`None` on a fully successful pause. That is
/// deliberate: `status` remains the outcome discriminator, and the labelled
/// prefixes keep a `reason:` context row from reading as a failure. Same shape
/// and rationale as [`queue_pause_audit_context`], with the extra
/// `on_behalf_of` contribution this route's body-supplied `actor` needs.
fn activity_pause_audit_context(
    reason: Option<&str>,
    on_behalf_of: Option<&str>,
    partial: Option<&str>,
) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if let Some(reason) = reason.map(str::trim).filter(|r| !r.is_empty()) {
        parts.push(format!("reason: {reason}"));
    }
    if let Some(label) = on_behalf_of.map(str::trim).filter(|l| !l.is_empty()) {
        parts.push(label.to_string());
    }
    if let Some(partial) = partial.map(str::trim).filter(|p| !p.is_empty()) {
        parts.push(format!("failures: {partial}"));
    }
    (!parts.is_empty()).then(|| parts.join(" | "))
}

/// `POST /activities/{activity_name}/resume` — release the hold (issue #807).
///
/// Held tasks become claimable again at once. The time they spent held is
/// credited back to `scheduled_at`, so the thaw does not retroactively
/// schedule-to-start-time-out the whole backlog. Idempotent: resuming an
/// activity that is not paused is a `200` no-op (`newly_resumed: false`).
pub(super) async fn resume_activity_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(activity_name): Path<String>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    const ROUTE: &str = "POST /activities/{activity_name}/resume";
    let audit = audit_context(&headers, &api_state);

    // The body is optional; when present it must be `{}` (see
    // `ResumeActivityRequest`).
    if !body.is_empty()
        && let Err(error) = serde_json::from_slice::<ResumeActivityRequest>(&body)
    {
        let summary = format!("invalid request body: {error}");
        return reject_activity_pause(
            &api_state,
            &audit,
            OP_ACTIVITY_RESUME,
            ROUTE,
            &activity_name,
            AutumnError::bad_request_msg(summary.clone()),
            &summary,
        )
        .await;
    }

    let (canonical_activity, targets, mut failures) = match prepare_activity_pause_targets(
        &api_state,
        &audit,
        &activity_name,
        OP_ACTIVITY_RESUME,
        ROUTE,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    let (actor, source, request_id) = audit;

    let applied =
        apply_activity_resume_across_shards(&targets, &canonical_activity, &mut failures).await;
    let provenance = summarise_activity_resume_provenance(&applied.per_shard);

    if !applied.any_ok {
        let summary = failures.join("; ");
        write_activity_pause_audit(
            &targets,
            &actor,
            &source,
            request_id.as_deref(),
            OP_ACTIVITY_RESUME,
            ROUTE,
            &canonical_activity,
            STATUS_FAILED,
            activity_pause_audit_context(
                released_holds_audit_reason(&provenance.released_groups).as_deref(),
                None,
                Some(&summary),
            )
            .as_deref(),
        )
        .await;
        return AutumnError::internal_server_error_msg(format!(
            "activity resume failed: {summary}"
        ))
        .into_response();
    }

    // A resume that did not reach every shard leaves work still held on the
    // shards it missed. That is the safe direction. But an unqualified success
    // would leave an operator believing the thaw is complete while a backlog
    // sits frozen. So it is surfaced with the same 207 / `status` vocabulary as
    // a partial pause.
    let partial = (!failures.is_empty()).then(|| failures.join("; "));
    let audit_context = activity_pause_audit_context(
        released_holds_audit_reason(&provenance.released_groups).as_deref(),
        None,
        partial.as_deref(),
    );
    write_activity_pause_audit(
        &targets,
        &actor,
        &source,
        request_id.as_deref(),
        OP_ACTIVITY_RESUME,
        ROUTE,
        &canonical_activity,
        if partial.is_some() {
            STATUS_FAILED
        } else {
            STATUS_SUCCEEDED
        },
        audit_context.as_deref(),
    )
    .await;
    record_activity_pause_metric(
        &api_state,
        &canonical_activity,
        ::autumn_harvest::telemetry::ActivityPauseAction::Resume,
        applied.newly_resumed,
    );

    activity_resume_response(&canonical_activity, &applied, &provenance, partial)
}

/// Build the `POST /activities/{activity_name}/resume` response body.
///
/// Split out of the handler for the same reason as
/// [`activity_pause_response`] and `resume_queue_response`.
fn activity_resume_response(
    canonical_activity: &str,
    applied: &ActivityResumeApplication,
    provenance: &ActivityResumeProvenance,
    partial: Option<String>,
) -> axum::response::Response {
    let (status_code, ok, status) = queue_pause_partial_status(partial.as_deref());
    let mut payload = serde_json::json!({
        "ok": ok,
        "status": status,
        "activity_name": canonical_activity,
        "newly_resumed": applied.newly_resumed,
        "released_task_count": applied.released_task_count,
        "paused_duration_secs": applied.paused_duration_secs,
        // The resume DELETES the pause rows, so this is the only surviving
        // record of what was released. The summary describes the LONGEST hold
        // (the same shard `paused_duration_secs` reports, so the two are
        // coherent) and `shards` keeps every shard's own released provenance.
        "released_reason": provenance.released_reason,
        "released_paused_by": provenance.released_paused_by,
        "provenance_uniform": provenance.uniform(),
        "shards": provenance.shards,
    });
    queue_pause_attach_partial(&mut payload, partial);
    (status_code, Json(payload)).into_response()
}

/// The registered-catalogue facts `GET /activities` reports for an activity
/// type, independent of whether it is paused.
#[derive(Clone, Copy)]
pub(super) struct ActivityCatalogEntry {
    /// The queue this activity dispatches on (`"default"` when undeclared).
    /// An operator needs it to choose between this per-type hold and the
    /// coarser queue pause (#619).
    pub(super) queue_name: &'static str,
    /// Local activities run inline on the workflow worker and never take a
    /// `harvest_task_queue` row, so a pause cannot hold one. Reported so the
    /// read makes that visible rather than leaving an operator to wonder why a
    /// hold is holding nothing.
    pub(super) is_local: bool,
}

/// Snapshot the registered activity catalogue for the read endpoints.
fn registered_activity_catalog(
    runtime: &HarvestApiRuntime,
) -> std::collections::BTreeMap<String, ActivityCatalogEntry> {
    runtime
        .registry
        .activities
        .values()
        .map(|info| {
            (
                info.name.to_string(),
                ActivityCatalogEntry {
                    queue_name: info.default_queue.unwrap_or("default"),
                    is_local: info.is_local,
                },
            )
        })
        .collect()
}

/// The operator-facing refusal when a pause could not possibly hold the named
/// activity, or `None` when the pause may proceed.
///
/// # Why a pause on a local activity must be refused, not recorded
///
/// A `local = true` activity (issue #98) runs **inline on the workflow worker**
/// inside the workflow task. It never takes a `harvest_task_queue` row. So the
/// claim-path gate this feature is built on has nothing to skip. The pause row
/// is written, the read model reports a hold, and every new invocation keeps
/// running. Answering `ok: true` / `newly_paused: true` there is worse than
/// answering nothing. During an incident it is the single call an operator
/// makes to stop a broken dependency, and nobody re-reads a mutation that said
/// it worked.
///
/// [`::autumn_harvest::activity_pause::validate_activity_name`] rejects a
/// whitespace-padded name rather than trimming it, for the same reason. Only
/// rejecting cannot lie. During an outage a `400` naming the problem beats a
/// false green.
///
/// # Why an unregistered name still passes
///
/// These routes deliberately accept names this management node does not
/// register. A management node need not register every activity the fleet
/// runs. The read endpoints' 404-vs-503 rule preserves the same case.
/// Refusing an unknown name would break pausing a genuinely remote activity,
/// the feature's primary use. Only a name the node registers **and** knows to
/// be local is refused.
pub(super) fn local_activity_pause_refusal(
    catalog: &std::collections::BTreeMap<String, ActivityCatalogEntry>,
    activity_name: &str,
) -> Option<String> {
    catalog
        .get(activity_name)
        .filter(|entry| entry.is_local)
        .map(|_| {
            format!(
                "activity '{activity_name}' is registered as a local activity \
                 (#[activity(local = true)]): it runs inline on the workflow worker and never \
                 takes a task-queue row, so a pause cannot hold it. Refusing rather than \
                 reporting a hold that would hold nothing. To contain it, pause the queue the \
                 calling workflows are dispatched on (POST /queues/{{queue_name}}/pause, issue \
                 #619), or rely on the activity's circuit breaker if one is declared (issue #369)."
            )
        })
}

/// [`prepare_activity_pause_targets`] plus the pause-only refusal of an
/// activity a hold could not possibly reach (issue #807 review).
///
/// The refusal runs AFTER name validation, so a malformed name still reports
/// the malformation rather than this. It runs BEFORE any pause row is written,
/// so a refusal leaves no phantom hold behind. The decision itself lives in the
/// pure [`local_activity_pause_refusal`] so it is testable without a runtime.
///
/// Resume deliberately does **not** get this check: a local pause row written
/// by an older build must stay removable.
///
/// Deliberately fails **open** when the runtime is not installed yet. Without
/// it, local and remote cannot be told apart. Treating an unknowable activity
/// as remote matches how an unregistered name is already handled. Failing
/// closed would refuse EVERY pause during the boot window. That includes the
/// ordinary remote ones an operator needs most mid-incident. The case it would
/// guard is merely today's behaviour.
#[allow(clippy::result_large_err)]
async fn prepare_activity_pause_targets_checked(
    api_state: &HarvestApiState,
    audit: &QueuePauseAuditCtx,
    activity_name: &str,
    route: &'static str,
) -> Result<
    (
        String,
        Vec<(i32, ::autumn_harvest::worker::DbPool)>,
        Vec<String>,
    ),
    axum::response::Response,
> {
    let prepared =
        prepare_activity_pause_targets(api_state, audit, activity_name, OP_ACTIVITY_PAUSE, route)
            .await?;
    let canonical = &prepared.0;
    let Ok(runtime) = api_state.runtime() else {
        return Ok(prepared);
    };
    let catalog = registered_activity_catalog(&runtime);
    let Some(summary) = local_activity_pause_refusal(&catalog, canonical) else {
        return Ok(prepared);
    };
    Err(reject_activity_pause(
        api_state,
        audit,
        OP_ACTIVITY_PAUSE,
        route,
        canonical,
        map_error(::autumn_harvest::error::HarvestError::Config(
            summary.clone(),
        )),
        &summary,
    )
    .await)
}

/// Write one activity entry's pause block.
///
/// The paused arm and the not-paused arm write the **same key set**, so a
/// consumer never branches on which arm produced the entry.
fn insert_activity_pause_fields(
    map: &mut serde_json::Map<String, Value>,
    shard_rows: &[(i32, ::autumn_harvest::activity_pause::PausedActivity)],
    expected_shards: &[i32],
) {
    let Some((_, earliest)) = shard_rows
        .iter()
        .min_by_key(|(shard_id, row)| (row.paused_at, *shard_id))
    else {
        map.insert("paused".to_string(), Value::Bool(false));
        map.insert("effective_scope".to_string(), Value::Null);
        map.insert("paused_at".to_string(), Value::Null);
        map.insert("paused_reason".to_string(), Value::Null);
        map.insert("paused_actor".to_string(), Value::Null);
        map.insert("scope_shard_id".to_string(), Value::Null);
        map.insert("held_task_count".to_string(), serde_json::json!(0));
        map.insert("provenance_uniform".to_string(), Value::Bool(true));
        map.insert("shards".to_string(), serde_json::json!([]));
        return;
    };

    let uniform = shard_rows.iter().all(|(_, row)| {
        row.reason == earliest.reason
            && row.paused_by == earliest.paused_by
            && row.scope_shard_id == earliest.scope_shard_id
    });
    let held_total: i64 = shard_rows.iter().map(|(_, row)| row.held_task_count).sum();

    // Real coverage, not stored intent. REUSES the queue-pause classifier
    // rather than restating the rule, so the two read models can never
    // disagree about what "fleet-wide" means.
    let holding: Vec<i32> = shard_rows.iter().map(|(shard_id, _)| *shard_id).collect();
    let scopes: Vec<Option<i32>> = shard_rows
        .iter()
        .map(|(_, row)| row.scope_shard_id)
        .collect();
    let coverage =
        ::autumn_harvest::queue_pause::classify_pause_coverage(&holding, &scopes, expected_shards);

    map.insert("paused".to_string(), Value::Bool(true));
    map.insert("effective_scope".to_string(), serde_json::json!(coverage));
    map.insert(
        "paused_at".to_string(),
        serde_json::json!(earliest.paused_at),
    );
    map.insert(
        "paused_reason".to_string(),
        Value::String(earliest.reason.clone()),
    );
    map.insert(
        "paused_actor".to_string(),
        Value::String(earliest.paused_by.clone()),
    );
    map.insert(
        "scope_shard_id".to_string(),
        serde_json::json!(earliest.scope_shard_id),
    );
    map.insert("held_task_count".to_string(), serde_json::json!(held_total));
    map.insert("provenance_uniform".to_string(), Value::Bool(uniform));
    map.insert(
        "shards".to_string(),
        serde_json::json!(
            shard_rows
                .iter()
                .map(|(shard_id, row)| serde_json::json!({
                    "shard_id": shard_id,
                    "reason": row.reason,
                    "paused_by": row.paused_by,
                    "paused_at": row.paused_at,
                    "scope_shard_id": row.scope_shard_id,
                    "held_task_count": row.held_task_count,
                }))
                .collect::<Vec<_>>()
        ),
    );
}

/// A single-activity read found nothing: is that a definitive "does not exist",
/// or an unanswerable question?
///
/// Returning `404` asserts nonexistence. That holds only when every expected
/// shard was inspected. A pause row living **only** on an unreachable shard
/// produces the same empty result. The routes deliberately accept unregistered
/// names, since a management node need not register every activity the fleet
/// runs. So this state is reachable, not theoretical. A `404` there tells an
/// operator the hold does not exist while it holds work on the unread shard.
///
/// So the read fails **closed** with `503` while any shard is unaccounted for,
/// and names those shards. The `(workflow_name, workflow_id)` resolver (issue
/// #805) applies the same rule for the same reason: "fail closed with 503
/// rather than risk a false 404".
pub(super) fn activity_missing_error(
    activity_name: &str,
    status: shard_fanout::FanoutStatus,
    unavailable: &[shard_fanout::UnavailableShard],
) -> AutumnError {
    if matches!(status, shard_fanout::FanoutStatus::Complete) {
        return AutumnError::not_found_msg(format!(
            "activity '{activity_name}' is not registered and is not paused"
        ));
    }
    let shards = unavailable
        .iter()
        .map(|u| u.shard_id.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    AutumnError::service_unavailable_msg(format!(
        "activity '{activity_name}' is not registered here and no pause row was found, \
         but shard(s) [{shards}] could not be inspected; cannot rule out a hold there \
         without risking a false 404"
    ))
}

/// The shard set a hold is expected to span, as a sorted `Vec`.
///
/// One definition shared by the queue-pause (#619) and activity-pause (#807)
/// read models. Both derive real coverage from the shards the fleet is
/// *supposed* to have. Computing that two ways is how the two surfaces would
/// come to disagree on whether one partially-applied hold is fleet-wide.
pub(super) fn expected_shard_ids(api_state: &HarvestApiState) -> Vec<i32> {
    let pools = shard_fanout::pools_by_shard(api_state);
    shard_fanout::expected_shards(api_state, &pools)
        .into_iter()
        .collect()
}

/// Merge the registered activity catalogue with the cross-shard pause rows into
/// one entry per activity type.
///
/// The list is driven by the **registered catalogue**, not the pause table. So
/// a healthy activity appears with `paused: false`. The read is a fleet
/// inventory an operator scans during an incident. A list of only the broken
/// things could not answer "is `charge_card` held?".
///
/// A paused activity that this process does **not** have registered is still
/// listed, flagged `registered: false`. Pause deliberately does not require
/// registration, since a management node need not register every activity the
/// fleet runs (see [`prepare_activity_pause_targets`]). Without this, a
/// mistyped hold would be invisible on the one surface an operator uses to find
/// it, and would keep silently holding nothing forever.
///
/// Per-activity pause provenance follows the same rules as the mutation
/// response:
///
/// - The top-level summary is the **earliest** hold (tie-broken by shard id).
/// - `held_task_count` is the fleet-wide sum.
/// - `shards` carries every shard's own row.
/// - `provenance_uniform` compares `(reason, paused_by, scope_shard_id)`. It
///   deliberately skips `paused_at`, since each shard stamps its own `NOW()`.
///
/// `effective_scope` reports how much of the fleet the hold is **actually** in
/// effect on. It derives from `expected_shards`, not from the stored
/// `scope_shard_id` (issue #807 review). The distinction is load-bearing. A
/// fleet-wide pause that only reached some shards returns 207 at mutation time.
/// But the rows it *did* write are byte-identical to a complete hold
/// (`scope_shard_id = NULL`), and the shards it missed hold no row at all. A
/// later read that reaches every shard then has a `complete` status and rows
/// that agree. Reading intent alone would present a clean fleet-wide hold while
/// part of the fleet keeps dispatching the very activity the operator believes
/// they stopped. An activity that is not held reports `null`: there is no hold,
/// so there is no coverage, mirroring the other null provenance fields.
pub(super) fn merge_activity_catalog_rows(
    catalog: &std::collections::BTreeMap<String, ActivityCatalogEntry>,
    rows: Vec<(i32, ::autumn_harvest::activity_pause::PausedActivity)>,
    expected_shards: &[i32],
) -> Vec<Value> {
    let mut paused_by_activity: std::collections::BTreeMap<
        String,
        Vec<(i32, ::autumn_harvest::activity_pause::PausedActivity)>,
    > = std::collections::BTreeMap::new();
    for (shard_id, row) in rows {
        paused_by_activity
            .entry(row.activity_name.clone())
            .or_default()
            .push((shard_id, row));
    }

    // `BTreeMap` keys are already sorted, so the union is emitted in a stable
    // name order without a second sort. Owned keys, because the loop below
    // drains `paused_by_activity` as it goes.
    let names: std::collections::BTreeSet<String> = catalog
        .keys()
        .chain(paused_by_activity.keys())
        .cloned()
        .collect();

    names
        .into_iter()
        .map(|name| {
            let name = name.as_str();
            let registered = catalog.get(name);
            let mut entry = serde_json::json!({
                "activity_name": name,
                "registered": registered.is_some(),
                "queue_name": registered.map(|e| e.queue_name),
                "is_local": registered.map(|e| e.is_local),
            });

            let mut shard_rows = paused_by_activity.remove(name).unwrap_or_default();
            shard_rows.sort_by_key(|(shard_id, _)| *shard_id);

            #[expect(clippy::expect_used, reason = "a `json!` object literal is an object")]
            let map = entry
                .as_object_mut()
                .expect("json! object literal is an object");
            insert_activity_pause_fields(map, &shard_rows, expected_shards);
            entry
        })
        .collect()
}

/// Read every activity's pause state across the fleet, degrading gracefully.
///
/// An unreachable shard is named in `unavailable_shards` and drops `status` to
/// `partial` rather than failing the read. But a `paused: false` on a partial
/// read only means "not paused on the reachable shards". So both read
/// endpoints surface `status` alongside the data.
async fn observe_activity_pause_rows(
    api_state: &HarvestApiState,
) -> Result<FanoutRows<(i32, ::autumn_harvest::activity_pause::PausedActivity)>, AutumnError> {
    let observations = observe_shards(api_state, |shard_id, mut conn| async move {
        ::autumn_harvest::activity_pause::list_paused_activities(&mut conn)
            .await
            .map(|rows| {
                rows.into_iter()
                    .map(|row| (shard_id, row))
                    .collect::<Vec<_>>()
            })
            .map_err(|e| e.to_string())
    })
    .await?;
    Ok(collect_fanout_rows(observations))
}

/// `GET /activities` — every registered activity type with its pause state
/// (issue #807).
pub(super) async fn list_activities_handler(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Value>, AutumnError> {
    let runtime = api_state.runtime()?;
    let catalog = registered_activity_catalog(&runtime);
    let collected = observe_activity_pause_rows(&api_state).await?;
    let expected = expected_shard_ids(&api_state);

    Ok(Json(serde_json::json!({
        "activities": merge_activity_catalog_rows(&catalog, collected.rows, &expected),
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}

/// `GET /activities/{activity_name}` — one activity type's pause state
/// (issue #807).
///
/// `404` when the name is neither registered on this node **nor** currently
/// paused anywhere the read could reach. The pause arm of that rule matters. An
/// activity that is holding work is a real thing an operator must be able to
/// inspect, and then resume. A 404 only because this process lacks its handler
/// would be a lie told during the incident the endpoint exists for.
pub(super) async fn get_activity_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(activity_name): Path<String>,
) -> Result<Json<Value>, AutumnError> {
    let runtime = api_state.runtime()?;
    // Validate before looking anything up, so the read and the two writes agree
    // on what a valid name is. Without this, `GET /activities/%20charge_card%20`
    // answers 404 ("not registered and not paused"). But
    // `POST /activities/%20charge_card%20/pause` answers 400. The same input
    // gets two diagnoses, and the 404 misleads: it implies the activity does
    // not exist, not that the name is invalid.
    let activity_name = ::autumn_harvest::activity_pause::validate_activity_name(&activity_name)
        .map_err(|e| AutumnError::bad_request_msg(e.to_string()))?;
    let catalog = registered_activity_catalog(&runtime);
    let collected = observe_activity_pause_rows(&api_state).await?;

    // Filter to the requested name BEFORE merging so an unrelated activity's
    // rows can never leak into a single-record read.
    let rows: Vec<_> = collected
        .rows
        .into_iter()
        .filter(|(_, row)| row.activity_name == activity_name)
        .collect();
    let narrowed_catalog: std::collections::BTreeMap<String, ActivityCatalogEntry> = catalog
        .get(&activity_name)
        .map(|found| (activity_name.clone(), *found))
        .into_iter()
        .collect();
    let expected = expected_shard_ids(&api_state);
    let mut merged = merge_activity_catalog_rows(&narrowed_catalog, rows, &expected);

    // `merge_activity_catalog_rows` emits one entry per name in the union of
    // (catalogue, pause rows). Both are already narrowed to this name. So an
    // empty result means the name is unknown *on the shards that answered*.
    // That equals "unknown" only when every shard answered.
    let Some(activity) = merged.pop() else {
        return Err(activity_missing_error(
            &activity_name,
            collected.status,
            &collected.unavailable_shards,
        ));
    };

    Ok(Json(serde_json::json!({
        "activity": activity,
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}
