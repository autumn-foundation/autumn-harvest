//! Queue pause and resume routes.

use super::activity_pause::expected_shard_ids;
use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::fairness::merge_paused_queue_rows;
use super::list_query::observe_shards;
use super::parsing::truncate_operator_reason;
use super::state::HarvestApiState;
use crate::shard_fanout;
use autumn_harvest::audit::{
    self, OP_QUEUE_PAUSE, OP_QUEUE_RESUME, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_QUEUE,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde_json::Value;

// ── Task-queue pause / resume (issue #619) ───────────────────────────────────

/// Body of `POST /admin/queues/{queue_name}/pause`.
///
/// `deny_unknown_fields` because the **absence** of `shard_id` is meaningful
/// here: it selects the fleet-wide default. Serde's default leniency would
/// accept a typo like `{"reason": "…", "shard": 1}` as `shard_id: None`. That
/// silently widens a shard-scoped request to the whole fleet. On the resume
/// sibling it releases every hold mid-outage and reports success (issue #619
/// review). The body is parsed with `serde_json::from_slice`, so the resulting
/// error already flows through this route's audited `400`.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PauseQueueRequest {
    /// Human-readable reason for the hold, surfaced on the read API and in the
    /// Vantage UI. Required — an unexplained hold is an incident-response
    /// hazard for the next operator.
    pub reason: String,
    /// `None` (default) = fleet-wide: the hold is applied on every shard.
    /// `Some(n)` scopes it to shard `n` only.
    #[serde(default)]
    pub shard_id: Option<i32>,
}

/// Body of `POST /admin/queues/{queue_name}/resume`.
///
/// `deny_unknown_fields` for the reason on [`PauseQueueRequest`], which bites
/// harder here: this is the *destructive* direction. A typo'd `shard` field
/// would release the hold of every shard, not the one named. A one-character
/// mistake would resume dispatch across the entire fleet into an outage. An
/// empty body is still accepted (fleet-wide by design). It never reaches the
/// deserializer.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeQueueRequest {
    /// `None` (default) = release the hold on every shard. `Some(n)` releases
    /// only shard `n`.
    #[serde(default)]
    pub shard_id: Option<i32>,
}

/// The shards a queue pause/resume will touch, and any shard the router knows
/// about that this process has no pool for.
pub(super) type QueuePauseTargets = (Vec<(i32, ::autumn_harvest::worker::DbPool)>, Vec<i32>);

/// Resolve the shard pools a pause/resume should touch, plus any shard the
/// router knows about that this process has no pool for.
///
/// `None` → every shard (fleet-wide, the default). `Some(n)` → shard `n` only.
///
/// The expected-shard set comes from [`shard_fanout::expected_shards`], not
/// from the local pool map, for the reason that helper documents. The router
/// may know a shard that this process has no pool for yet, during a shard-add
/// rollout. Such a shard must be *reported*, never silently omitted. Otherwise
/// a fleet-wide pause returns an unqualified success while that shard keeps
/// dispatching into the outage. With no diagnostic at all, that is strictly
/// worse than the partial-failure signal.
///
/// A poolless-but-known shard named explicitly is a `503`, not a `400`. The
/// shard id is real, but this process cannot reach it. "Unknown `shard_id`"
/// would point the operator at a typo instead of the actual condition.
fn queue_pause_target_pools(
    api_state: &HarvestApiState,
    shard_id: Option<i32>,
) -> Result<QueuePauseTargets, AutumnError> {
    if api_state.storage_pool().is_err() {
        return Err(AutumnError::service_unavailable_msg(
            "harvest storage pool is not configured",
        ));
    }
    let pools = shard_fanout::pools_by_shard(api_state);
    let expected = shard_fanout::expected_shards(api_state, &pools);
    match shard_id {
        None => {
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
        Some(target) => pools.get(&target).map_or_else(
            || {
                if expected.contains(&target) {
                    Err(AutumnError::service_unavailable_msg(format!(
                        "shard {target} is known to the router but has no pool in this process"
                    )))
                } else {
                    Err(AutumnError::bad_request_msg(format!(
                        "unknown shard_id {target}"
                    )))
                }
            },
            |pool| Ok((vec![(target, pool.clone())], Vec::new())),
        ),
    }
}

/// A hold that did not reach every target shard is NOT in effect fleet-wide.
/// The shards it missed keep dispatching into the outage the operator is trying
/// to ride out. A `200 {"ok": true}` with the detail buried in a string field
/// is the one way this feature can silently fail an incident. So a partial
/// application is `207` with `ok: false`. It uses the same `status` /
/// `partial_failures` vocabulary as the read side. Re-issuing is safe, because
/// both operations are idempotent.
pub(super) const fn queue_pause_partial_status(
    partial: Option<&str>,
) -> (StatusCode, bool, &'static str) {
    if partial.is_some() {
        (StatusCode::MULTI_STATUS, false, "partial")
    } else {
        (StatusCode::OK, true, "complete")
    }
}

/// Fold a partial-failure summary into a pause/resume response payload.
pub(super) fn queue_pause_attach_partial(payload: &mut Value, partial: Option<String>) {
    if let Some(partial) = partial
        && let Some(map) = payload.as_object_mut()
    {
        map.insert("partial_failures".to_string(), Value::String(partial));
    }
}

/// The `(actor, source, request_id)` triple every pause/resume audit row needs.
pub(super) type QueuePauseAuditCtx = (String, String, Option<String>);

/// Audit a rejected pause/resume and turn the error into a response.
///
/// An incident review needs to see each rejected hold attempt on a fleet-wide
/// dispatch kill switch. So every rejection path is audited, symmetric with the
/// malformed-id handling of `fail_activity_now`.
pub(super) async fn reject_queue_pause(
    api_state: &HarvestApiState,
    audit: &QueuePauseAuditCtx,
    operation: &'static str,
    route: &'static str,
    queue_name: &str,
    status_error: AutumnError,
    summary: &str,
) -> axum::response::Response {
    let (actor, source, request_id) = audit;
    write_queue_pause_rejection_audit(
        api_state,
        actor,
        source,
        request_id.as_deref(),
        operation,
        route,
        queue_name,
        summary,
    )
    .await;
    status_error.into_response()
}

/// Validate the queue name and resolve the target shards for a pause/resume.
///
/// On rejection the audit row is written here and a ready-to-send response is
/// returned in `Err`, so both handlers share one rejection contract. The
/// returned `Vec<String>` seeds the per-shard failure list with any shard the
/// router knows about but this process cannot reach.
#[allow(clippy::result_large_err)]
pub(super) async fn prepare_queue_pause_targets(
    api_state: &HarvestApiState,
    audit: &QueuePauseAuditCtx,
    queue_name: &str,
    shard_id: Option<i32>,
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
    let canonical_queue = match ::autumn_harvest::queue_pause::validate_queue_name(queue_name) {
        Ok(canonical) => canonical,
        Err(error) => {
            let summary = error.to_string();
            return Err(reject_queue_pause(
                api_state,
                audit,
                operation,
                route,
                queue_name,
                map_error(error),
                &summary,
            )
            .await);
        }
    };
    let (targets, unreachable) = match queue_pause_target_pools(api_state, shard_id) {
        Ok(resolved) => resolved,
        Err(error) => {
            let summary = format!("{error:?}");
            return Err(reject_queue_pause(
                api_state, audit, operation, route, queue_name, error, &summary,
            )
            .await);
        }
    };
    let failures = unreachable
        .iter()
        .map(|shard| format!("shard {shard}: known to the router but has no pool in this process"))
        .collect();
    Ok((canonical_queue, targets, failures))
}

/// Parse and validate a pause request body.
///
/// A hold with no stated reason is an incident-response hazard for the next
/// operator, so an empty `reason` is rejected here rather than stored. On
/// rejection the audit row is written and a ready-to-send response returned in
/// `Err`, matching [`prepare_queue_pause_targets`]'s contract.
#[allow(clippy::result_large_err)]
async fn parse_pause_request(
    api_state: &HarvestApiState,
    audit: &QueuePauseAuditCtx,
    queue_name: &str,
    body: &axum::body::Bytes,
    route: &'static str,
) -> Result<PauseQueueRequest, axum::response::Response> {
    let mut request: PauseQueueRequest = match serde_json::from_slice(body) {
        Ok(request) => request,
        Err(error) => {
            let summary = format!("invalid request body: {error}");
            return Err(reject_queue_pause(
                api_state,
                audit,
                OP_QUEUE_PAUSE,
                route,
                queue_name,
                AutumnError::bad_request_msg(summary.clone()),
                &summary,
            )
            .await);
        }
    };
    if request.reason.trim().is_empty() {
        let summary = "a queue pause requires a non-empty reason";
        return Err(reject_queue_pause(
            api_state,
            audit,
            OP_QUEUE_PAUSE,
            route,
            queue_name,
            AutumnError::bad_request_msg(summary),
            summary,
        )
        .await);
    }
    // Normalize here, where the non-empty rule is enforced, so the validated
    // value IS the stored value.
    //
    // The handler bounds this reason with `truncate_operator_reason` before the
    // core sees it, and the core independently re-rejects a whitespace-only
    // reason. Validating the raw string and then truncating a *different* one
    // lets the two disagree. Take a reason of 500+ leading spaces and then real
    // text. It passes the check above, because it trims to something. It
    // truncates to pure whitespace, and every shard rejects it. That surfaces
    // as an opaque 500 with the queue still dispatching, not the audited 400
    // this route promises. Trimming first makes that impossible by
    // construction, not by a second check. The trimmed string is non-empty and
    // starts with a non-whitespace character, so any non-empty prefix of it
    // still contains one. It also stops leading whitespace from eating the
    // operator's actual words out of the 500-character budget.
    request.reason = request.reason.trim().to_string();
    Ok(request)
}

/// The fleet-wide roll-up of a pause applied shard by shard.
struct PauseApplication {
    /// True when at least one shard transitioned from dispatching to held.
    newly_paused: bool,
    /// Held tasks summed across every shard the hold reached.
    held_task_count: i64,
    /// Every shard that applied the hold, with its own effective row.
    ///
    /// Kept per-shard, not collapsed to the first success. A re-pause keeps
    /// each shard's ORIGINAL provenance. So a fleet-wide request over
    /// pre-existing scoped holds leaves the shards disagreeing. One shard's
    /// reason, actor, timestamp and scope on the fleet-wide `held_task_count`
    /// would then be untrue for the rest of the fleet (issue #619 review).
    per_shard: Vec<(i32, ::autumn_harvest::queue_pause::PauseOutcome)>,
}

/// Apply the hold on every target shard. A per-shard error goes into
/// `failures` and does not abort, so one unreachable shard cannot stop the
/// others from being held.
async fn apply_pause_across_shards(
    targets: &[(i32, ::autumn_harvest::worker::DbPool)],
    canonical_queue: &str,
    reason: &str,
    actor: &str,
    scope_shard_id: Option<i32>,
    failures: &mut Vec<String>,
) -> PauseApplication {
    let mut applied = PauseApplication {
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
        match ::autumn_harvest::queue_pause::pause_queue(
            &mut conn,
            canonical_queue,
            reason,
            actor,
            scope_shard_id,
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

/// The cross-shard provenance summary of a pause, plus each shard's own row.
pub(super) struct PauseProvenance<'a> {
    /// The earliest hold — the deterministic top-level summary.
    pub(super) effective: &'a ::autumn_harvest::queue_pause::PauseOutcome,
    /// False when the shards disagree on `(reason, paused_by, scope_shard_id)`.
    pub(super) uniform: bool,
    /// Per-shard detail, so a divergent hold loses nothing.
    pub(super) shards: Vec<Value>,
    /// Every hold in effect, deduplicated by `(reason, operator)` and ordered
    /// earliest first.
    ///
    /// [`Self::shards`] goes only to the transient HTTP response. The durable
    /// audit row carries this. So an idempotent re-pause records the provenance
    /// actually holding the fleet, not the request's.
    pub(super) held_groups: Vec<HeldHoldGroup>,
}

/// Summarise a fleet-wide pause without discarding any shard's provenance.
///
/// The top-level summary is the **earliest** hold, tie-broken by shard id.
/// `merge_paused_queue_rows` and the Vantage banner use the same rule. So the
/// mutation response, the read endpoint and the UI never tell an operator
/// three different stories about one hold. `uniform` compares
/// `(reason, paused_by, scope_shard_id)` and deliberately **not** `paused_at`.
/// Each shard stamps its own `NOW()`, so `paused_at` would flag almost every
/// healthy fleet-wide hold as divergent.
///
/// Returns `None` only when every target shard failed.
pub(super) fn summarise_pause_provenance(
    per_shard: &[(i32, ::autumn_harvest::queue_pause::PauseOutcome)],
) -> Option<PauseProvenance<'_>> {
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
    Some(PauseProvenance {
        effective,
        uniform,
        shards,
        held_groups,
    })
}

/// The fleet-wide roll-up of a resume applied shard by shard.
struct ResumeApplication {
    /// True when at least one shard actually released a hold.
    newly_resumed: bool,
    /// Tasks credited their held time back, summed across shards.
    released_task_count: i64,
    /// The longest hold released, in seconds.
    paused_duration_secs: i64,
    /// Every shard that completed, with the provenance it released.
    ///
    /// Per-shard rather than first-success: the resume DELETES the pause rows,
    /// so anything dropped here is gone for good. Independently-paused shards
    /// legitimately carry different reasons and operators, and an operator
    /// closing out an incident needs all of them (issue #619 review).
    per_shard: Vec<(i32, ::autumn_harvest::queue_pause::ResumeOutcome)>,
    /// True when at least one shard completed without error.
    any_ok: bool,
}

/// Release the hold on every target shard, appending any per-shard error to
/// `failures` rather than aborting.
async fn apply_resume_across_shards(
    targets: &[(i32, ::autumn_harvest::worker::DbPool)],
    canonical_queue: &str,
    actor: &str,
    failures: &mut Vec<String>,
) -> ResumeApplication {
    let mut applied = ResumeApplication {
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
        match ::autumn_harvest::queue_pause::resume_queue(&mut conn, canonical_queue, actor).await {
            Ok(outcome) => {
                applied.any_ok = true;
                applied.newly_resumed |= outcome.newly_resumed;
                applied.released_task_count += outcome.released_task_count;
                applied.paused_duration_secs = applied
                    .paused_duration_secs
                    .max(outcome.paused_duration_secs);
                // The resume deletes the pause row, so this is the last moment
                // the *why* is recoverable. Keep EVERY shard's, not just the
                // first, so an operator closing out an incident sees all the
                // holds they released.
                applied.per_shard.push((*shard_id, outcome));
            }
            Err(error) => failures.push(format!("shard {shard_id}: {error}")),
        }
    }
    applied
}

/// Identity of one released hold: `(reason, operator)`.
///
/// A named alias rather than an inline tuple so the grouping map below stays
/// under `clippy::type_complexity`.
pub(super) type ReleasedHoldKey = (String, Option<String>);

/// Cross-shard accumulator for one [`ReleasedHoldKey`].
///
/// The hold's identity lives in the map key, so this carries only the parts
/// that must be folded across shards. [`Self::finish`] assembles
/// [`ReleasedHoldGroup`] from the two together.
pub(super) struct HoldGroupFold {
    shard_ids: Vec<i32>,
    anchor_secs: i64,
    anchor_shard_id: i32,
}

impl HoldGroupFold {
    /// Seeded below the range of any real hold (`paused_duration_secs` is never
    /// negative) so the first shard observed always becomes the anchor.
    pub(super) const fn new() -> Self {
        Self {
            shard_ids: Vec::new(),
            anchor_secs: i64::MIN,
            anchor_shard_id: i32::MAX,
        }
    }

    /// Fold in one shard's release, keeping the group's longest hold as the
    /// anchor (lowest shard id on a tie, matching the single-anchor `max_by_key`
    /// this replaced).
    pub(super) fn observe(&mut self, shard_id: i32, paused_duration_secs: i64) {
        self.shard_ids.push(shard_id);
        if (paused_duration_secs, std::cmp::Reverse(shard_id))
            > (self.anchor_secs, std::cmp::Reverse(self.anchor_shard_id))
        {
            self.anchor_secs = paused_duration_secs;
            self.anchor_shard_id = shard_id;
        }
    }

    pub(super) fn finish(mut self, (reason, paused_by): ReleasedHoldKey) -> ReleasedHoldGroup {
        self.shard_ids.sort_unstable();
        ReleasedHoldGroup {
            reason,
            paused_by,
            shard_ids: self.shard_ids,
            anchor_secs: self.anchor_secs,
            anchor_shard_id: self.anchor_shard_id,
        }
    }
}

/// One distinct released hold — a `(reason, operator)` pair — and the shards it
/// covered.
///
/// Shards paused independently for the *same* incident collapse into one
/// entry. So the durable audit row grows with the number of genuinely distinct
/// holds (a small, operator-authored quantity), not with the shard count. The
/// common fleet-wide case still renders as a single line.
pub(super) struct ReleasedHoldGroup {
    /// Always `Some` at the source (the group is built only from outcomes that
    /// released a hold), so this is unwrapped to a `String` here.
    pub(super) reason: String,
    pub(super) paused_by: Option<String>,
    /// Ascending.
    shard_ids: Vec<i32>,
    /// This group's longest hold, and the shard that held it (lowest shard id on
    /// an internal tie).
    ///
    /// Ordering groups by `(anchor_secs, Reverse(anchor_shard_id))` descending
    /// reproduces exactly the single-anchor `max_by_key` the response's
    /// top-level fields use, so `released_groups[0]` is always the shard
    /// `paused_duration_secs` reports.
    pub(super) anchor_secs: i64,
    pub(super) anchor_shard_id: i32,
}

impl ReleasedHoldGroup {
    /// A hold whose operator is unrecorded still has to contribute its reason,
    /// so the missing name renders rather than dropping the entry.
    fn operator_label(&self) -> &str {
        self.paused_by.as_deref().unwrap_or("unknown")
    }

    /// `shards 0,2 by alice: stripe outage (held 900s)`
    fn render(&self) -> String {
        let ids = self
            .shard_ids
            .iter()
            .map(i32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let label = if self.shard_ids.len() == 1 {
            "shard"
        } else {
            "shards"
        };
        format!(
            "{label} {ids} by {}: {} (held {}s)",
            self.operator_label(),
            self.reason,
            self.anchor_secs
        )
    }
}

/// A held `(reason, operator)` pair — the identity of one hold in effect.
///
/// The pause mirror of [`ReleasedHoldKey`]. `paused_by` is a plain `String`,
/// not an `Option`. A pause row always records an operator: the route falls
/// back to the authenticated actor when the body supplies no label. A
/// *released* hold can come from a row written before that guarantee existed.
type HeldHoldKey = (String, String);

/// Cross-shard accumulator for one [`HeldHoldKey`].
///
/// The pause mirror of [`HoldGroupFold`], anchored on the EARLIEST stamp, not
/// the longest duration. At pause time nothing has been held for a measurable
/// span yet. The earliest hold is what the response's top-level provenance
/// reports.
struct HeldGroupFold {
    shard_ids: Vec<i32>,
    anchor_at: jiff::Timestamp,
    anchor_shard_id: i32,
}

impl HeldGroupFold {
    /// Seeded above the range of any real stamp so the first shard observed
    /// always becomes the anchor.
    const fn new() -> Self {
        Self {
            shard_ids: Vec::new(),
            anchor_at: jiff::Timestamp::MAX,
            anchor_shard_id: i32::MAX,
        }
    }

    /// Fold in one shard's hold, keeping the group's EARLIEST stamp as the
    /// anchor. A tie goes to the lowest shard id, matching the `min_by_key`
    /// that the response's top-level provenance uses.
    fn observe(&mut self, shard_id: i32, paused_at: jiff::Timestamp) {
        self.shard_ids.push(shard_id);
        if (paused_at, shard_id) < (self.anchor_at, self.anchor_shard_id) {
            self.anchor_at = paused_at;
            self.anchor_shard_id = shard_id;
        }
    }

    fn finish(mut self, (reason, paused_by): HeldHoldKey) -> HeldHoldGroup {
        self.shard_ids.sort_unstable();
        HeldHoldGroup {
            reason,
            paused_by,
            shard_ids: self.shard_ids,
            anchor_at: self.anchor_at,
            anchor_shard_id: self.anchor_shard_id,
        }
    }
}

/// One distinct hold in effect — a `(reason, operator)` pair — and the shards
/// carrying it.
///
/// The pause mirror of [`ReleasedHoldGroup`]. Shards holding for the *same*
/// incident collapse into one entry. So the durable audit row grows with the
/// number of genuinely distinct holds (a small, operator-authored quantity),
/// not with the shard count. The common fleet-wide case still renders as a
/// single line.
pub(super) struct HeldHoldGroup {
    reason: String,
    paused_by: String,
    /// Ascending.
    shard_ids: Vec<i32>,
    /// This group's earliest stamp, and the shard that carries it (lowest shard
    /// id on an internal tie).
    ///
    /// Ordering groups by `(anchor_at, anchor_shard_id)` ascending reproduces
    /// exactly the single-anchor `min_by_key` the response's top-level fields
    /// use, so `held_groups[0]` is always the shard the response reports.
    anchor_at: jiff::Timestamp,
    anchor_shard_id: i32,
}

impl HeldHoldGroup {
    /// `shards 0,2 by alice: stripe outage`
    ///
    /// No duration suffix (the resume sibling renders `(held Ns)`): at pause
    /// time nothing has been held for a measurable span, and the response
    /// already reports `paused_at`.
    fn render(&self) -> String {
        let ids = self
            .shard_ids
            .iter()
            .map(i32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let label = if self.shard_ids.len() == 1 {
            "shard"
        } else {
            "shards"
        };
        format!("{label} {ids} by {}: {}", self.paused_by, self.reason)
    }
}

/// Group the shards carrying a hold by the `(reason, operator)` they actually
/// hold it for, earliest hold first.
///
/// Feature-neutral (`&str`s and a timestamp), so the queue pause (#619) and the
/// per-activity pause (#807) share one definition. Their audit rows can never
/// drift on the same situation.
pub(super) fn group_held_holds<'a>(
    per_shard: impl IntoIterator<Item = (i32, &'a str, &'a str, jiff::Timestamp)>,
) -> Vec<HeldHoldGroup> {
    // Keyed by the hold's identity so shards sharing one incident collapse;
    // `BTreeMap` so groups that tie on the sort key below resolve
    // deterministically.
    let mut grouped: std::collections::BTreeMap<HeldHoldKey, HeldGroupFold> =
        std::collections::BTreeMap::new();
    for (shard_id, reason, paused_by, paused_at) in per_shard {
        grouped
            .entry((reason.to_string(), paused_by.to_string()))
            .or_insert_with(HeldGroupFold::new)
            .observe(shard_id, paused_at);
    }
    let mut groups: Vec<HeldHoldGroup> = grouped
        .into_iter()
        .map(|(key, fold)| fold.finish(key))
        .collect();
    groups.sort_by_key(|group| (group.anchor_at, group.anchor_shard_id));
    groups
}

/// Render the holds actually IN EFFECT for the durable audit trail.
///
/// The pause mirror of [`released_holds_audit_reason`]. It is also why a pause
/// audit row does not simply echo the request. `pause_queue` / `pause_activity`
/// keep each shard's ORIGINAL provenance on an idempotent re-pause. So the
/// request's reason can be in effect on no shard at all. The starkest case is a
/// re-pause that omits a reason and resolves to the default, while every shard
/// is still held for the original incident. The response body already reports
/// the effective provenance for exactly this reason (issue #619 review). This
/// keeps the durable row from telling a different story (issue #807 review).
/// That row outlives the response, since the resume `DELETE`s the pause rows.
///
/// A single hold keeps the plain single-line form. That is the overwhelmingly
/// common case, including a fleet-wide hold placed by one operator for one
/// incident. Its shard list is deliberately omitted there, as in the resume
/// sibling. With one `(reason, operator)` group there is nothing distinguishing
/// to attribute, and the response already reports the counts.
pub(super) fn held_holds_audit_reason(groups: &[HeldHoldGroup]) -> Option<String> {
    let (leading, rest) = groups.split_first()?;
    if rest.is_empty() {
        return Some(format!("hold by {}: {}", leading.paused_by, leading.reason));
    }
    let count = groups.len();
    let detail = groups
        .iter()
        .map(HeldHoldGroup::render)
        .collect::<Vec<_>>()
        // `; ` and not ` | `: the latter separates this contribution from the
        // partial-failure text in `queue_pause_audit_context`.
        .join("; ");
    Some(format!(
        "{count} holds in effect (earliest first); {detail}"
    ))
}

/// The cross-shard provenance summary of a resume, plus each shard's own row.
pub(super) struct ResumeProvenance {
    /// Reason of the longest-held (i.e. earliest-placed) released hold.
    pub(super) released_reason: Option<String>,
    /// Operator who placed that same hold.
    pub(super) released_paused_by: Option<String>,
    /// Every released hold, deduplicated by `(reason, operator)` and ordered
    /// longest-held first.
    ///
    /// The pause rows are already deleted by the time this exists. So the
    /// durable audit row must carry this, not the transient [`Self::shards`]
    /// response array.
    released_groups: Vec<ReleasedHoldGroup>,
    /// Per-shard detail for the HTTP response. The pause rows are already
    /// deleted, so this is the only surviving record of the other shards'
    /// operational counters.
    pub(super) shards: Vec<Value>,
}

impl ResumeProvenance {
    /// False when the shards that actually released disagree on
    /// `(released_reason, released_paused_by)`.
    ///
    /// Derived from the grouping rather than computed separately, so the flag
    /// and the audit rendering can never disagree about what "uniform" means.
    /// A fleet-wide no-op releases nothing and is trivially uniform.
    pub(super) const fn uniform(&self) -> bool {
        self.released_groups.len() <= 1
    }
}

/// Summarise a fleet-wide resume without discarding any shard's provenance.
///
/// The top-level reason/operator come from the **longest** hold released,
/// tie-broken by shard id. That is deliberately the same shard that the
/// `paused_duration_secs` maximum describes, so the summary is internally
/// coherent. Earlier, the duration could come from one shard and the reason
/// from another.
///
/// Only shards that actually released a hold carry provenance. A shard that
/// was not paused returns `None`. So the summary and the grouping consider just
/// those shards.
pub(super) fn summarise_resume_provenance(
    per_shard: &[(i32, ::autumn_harvest::queue_pause::ResumeOutcome)],
) -> ResumeProvenance {
    // Keyed by the hold's identity so shards sharing one incident collapse;
    // `BTreeMap` so groups that tie on the sort key below resolve
    // deterministically.
    let mut grouped: std::collections::BTreeMap<ReleasedHoldKey, HoldGroupFold> =
        std::collections::BTreeMap::new();
    for (shard_id, outcome) in per_shard {
        // A shard that was not paused releases no hold and must not drag the
        // summary or falsely flag divergence.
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
    ResumeProvenance {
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

/// Build the durable audit `error_summary` for a queue pause/resume, carrying
/// the effective **reason** alongside any partial-failure text.
///
/// `harvest_queue_pauses` holds the reason only while the hold is in effect,
/// because a resume `DELETE`s the row. Without this, the audit trail could say
/// who paused a queue but never *why*. A post-incident review asks exactly
/// that. `harvest_audit_log` has no metadata/details column. Adding one would
/// touch all ~188 `NewAuditRecord` construction sites for a shared primitive,
/// which is out of scope here. So the reason goes in the one free-text field
/// the record already has. A label keeps the two contributions distinct.
/// [`truncate_operator_reason`] already bounds the reason at the request
/// boundary.
///
/// As a result, `error_summary` is non-`None` on a fully successful pause.
/// That is deliberate. `status` (`STATUS_SUCCEEDED` / `STATUS_FAILED`) remains
/// the outcome discriminator. The labelled prefixes keep a `reason:` context
/// row from reading as a failure.
pub(super) fn queue_pause_audit_context(
    reason: Option<&str>,
    partial: Option<&str>,
) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if let Some(reason) = reason.map(str::trim).filter(|r| !r.is_empty()) {
        parts.push(format!("reason: {reason}"));
    }
    if let Some(partial) = partial.map(str::trim).filter(|p| !p.is_empty()) {
        parts.push(format!("failures: {partial}"));
    }
    (!parts.is_empty()).then(|| parts.join(" | "))
}

/// Every hold released by a resume, rendered for the durable audit trail.
///
/// The resume `DELETE`s the pause rows. Once the HTTP response is gone, this
/// audit row is the *only* surviving record of the holds' provenance. So it
/// carries **every** released `(reason, operator)` with the shards it covered.
/// A "shards disagreed" marker next to the longest hold is not enough. The
/// per-shard array in the response body is transient. Without this, a later
/// post-incident review could not recover why the other shards were held
/// (issue #619 review).
///
/// The longest hold leads, so the row stays coherent with the response's
/// top-level `released_reason` / `paused_duration_secs`.
///
/// A single released hold keeps the plain single-line form. That is the
/// overwhelmingly common case, including a fleet-wide hold placed by one
/// operator for one incident. Its shard list is deliberately omitted there.
/// With one `(reason, operator)` group there is nothing distinguishing to
/// attribute, and the response already reports the counts.
pub(super) fn resume_released_audit_reason(provenance: &ResumeProvenance) -> Option<String> {
    released_holds_audit_reason(&provenance.released_groups)
}

/// Render a set of released holds for the durable audit trail.
///
/// Extracted from [`resume_released_audit_reason`] so the per-activity-type
/// resume (issue #807) renders a byte-identical line for a byte-identical
/// situation. The two features show the same information to the same
/// operator, so they must never drift on how it reads.
pub(super) fn released_holds_audit_reason(groups: &[ReleasedHoldGroup]) -> Option<String> {
    let (leading, rest) = groups.split_first()?;
    if rest.is_empty() {
        return Some(format!(
            "released hold by {}: {}",
            leading.operator_label(),
            leading.reason
        ));
    }
    let count = groups.len();
    let detail = groups
        .iter()
        .map(ReleasedHoldGroup::render)
        .collect::<Vec<_>>()
        // `; ` and not ` | `: the latter separates this contribution from the
        // partial-failure text in `queue_pause_audit_context`.
        .join("; ");
    Some(format!("released {count} holds (longest first); {detail}"))
}

/// Best-effort audit row for a queue pause/resume.
///
/// Written on the first reachable target shard. The operation is a fleet-wide
/// control, so one row per request (not per shard) is the honest record.
#[allow(clippy::too_many_arguments)]
pub(super) async fn write_queue_pause_audit(
    targets: &[(i32, ::autumn_harvest::worker::DbPool)],
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    operation: &str,
    route: &'static str,
    queue_name: &str,
    shard_id: Option<i32>,
    status: &str,
    error_summary: Option<&str>,
) {
    for (_, pool) in targets {
        if let Ok(mut conn) = acquire_conn(pool).await {
            let ar = NewAuditRecord {
                actor,
                operation,
                target_type: TARGET_QUEUE,
                target_id: Some(queue_name),
                route_or_command: route,
                request_id,
                idempotency_key: None,
                status,
                error_summary,
                shard_id,
                source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return;
        }
    }
}

/// Best-effort `STATUS_FAILED` audit row for a *rejected* pause/resume.
///
/// A rejection happens before any shard target is resolved. So it cannot reuse
/// the target list of [`write_queue_pause_audit`], and it writes to the first
/// shard pool it can reach. An incident review needs each rejected attempt on a
/// fleet-wide dispatch kill switch. So a malformed body, a bad queue name, a
/// missing reason, or an unroutable shard all leave a trail. That is symmetric
/// with the malformed-id handling of `fail_activity_now`.
///
/// `queue_name` is the raw path segment, deliberately un-canonicalised: on the
/// rejection path it may be the very thing that was invalid.
#[allow(clippy::too_many_arguments)]
async fn write_queue_pause_rejection_audit(
    api_state: &HarvestApiState,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    operation: &str,
    route: &'static str,
    queue_name: &str,
    error_summary: &str,
) {
    let pools: Vec<_> = shard_fanout::pools_by_shard(api_state)
        .into_iter()
        .collect();
    write_queue_pause_audit(
        &pools,
        actor,
        source,
        request_id,
        operation,
        route,
        queue_name,
        None,
        STATUS_FAILED,
        Some(error_summary),
    )
    .await;
}

/// `POST /admin/queues/{queue_name}/pause` — hold dispatch on a task queue.
///
/// Held tasks stay `PENDING`: a pause never fails, retries, or dead-letters
/// work, and never aborts an already-`RUNNING` task (issue #619 AC2/AC3).
/// Idempotent — re-pausing an already-paused queue is a `200` no-op that
/// preserves the original reason and operator.
pub(super) async fn pause_queue_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(queue_name): Path<String>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    const ROUTE: &str = "POST /admin/queues/{queue_name}/pause";
    let audit = audit_context(&headers, &api_state);

    let request = match parse_pause_request(&api_state, &audit, &queue_name, &body, ROUTE).await {
        Ok(request) => request,
        Err(response) => return response,
    };
    // Bound the durable operator reason at the API boundary, so the core never
    // sees an arbitrarily long string. The reason is stored, re-serialized on
    // every read poll, and rendered into the Vantage Workers page. An operator
    // lands on that page during a queue-pause incident. Same cap and rationale
    // as every other operator reason on this router.
    let reason = truncate_operator_reason(&request.reason);

    let (canonical_queue, targets, mut failures) = match prepare_queue_pause_targets(
        &api_state,
        &audit,
        &queue_name,
        request.shard_id,
        OP_QUEUE_PAUSE,
        ROUTE,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    let (actor, source, request_id) = audit;

    let PauseApplication {
        newly_paused,
        held_task_count,
        per_shard,
    } = apply_pause_across_shards(
        &targets,
        &canonical_queue,
        &reason,
        &actor,
        request.shard_id,
        &mut failures,
    )
    .await;

    let Some(provenance) = summarise_pause_provenance(&per_shard) else {
        // Every target shard failed: report it rather than claiming a hold that
        // is not in effect anywhere.
        let summary = failures.join("; ");
        write_queue_pause_audit(
            &targets,
            &actor,
            &source,
            request_id.as_deref(),
            OP_QUEUE_PAUSE,
            ROUTE,
            &canonical_queue,
            request.shard_id,
            STATUS_FAILED,
            queue_pause_audit_context(Some(&reason), Some(summary.as_str())).as_deref(),
        )
        .await;
        return AutumnError::internal_server_error_msg(format!("queue pause failed: {summary}"))
            .into_response();
    };

    let partial = (!failures.is_empty()).then(|| failures.join("; "));
    // Carry the reason into the audit row. The resume deletes the pause row that
    // holds it, so this is its only permanent home. It is the EFFECTIVE
    // provenance, not the request's. An idempotent re-pause keeps each shard's
    // original row. Echoing the request would record a reason in effect on no
    // shard at all (issue #807 review).
    let audit_context = queue_pause_audit_context(
        held_holds_audit_reason(&provenance.held_groups).as_deref(),
        partial.as_deref(),
    );
    write_queue_pause_audit(
        &targets,
        &actor,
        &source,
        request_id.as_deref(),
        OP_QUEUE_PAUSE,
        ROUTE,
        &canonical_queue,
        request.shard_id,
        if partial.is_some() {
            STATUS_FAILED
        } else {
            STATUS_SUCCEEDED
        },
        audit_context.as_deref(),
    )
    .await;

    let (status_code, ok, status) = queue_pause_partial_status(partial.as_deref());
    let mut payload = serde_json::json!({
        "ok": ok,
        "status": status,
        "queue_name": canonical_queue,
        "newly_paused": newly_paused,
        // The EFFECTIVE provenance, not the request's, and the EARLIEST hold,
        // not whichever shard the fan-out reached first. `pause_queue` keeps
        // each shard's original row on an idempotent re-pause. Echoing the
        // request, or a first-success pick, would pair one story with a
        // fleet-wide `held_task_count` that is true for other shards (issue
        // #619 review). `shards` keeps every shard's own row, and
        // `provenance_uniform` flags the divergence in one field.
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

/// `POST /admin/queues/{queue_name}/resume` — release the hold.
///
/// Held tasks become claimable again at once. The time they spent held is
/// credited back to `scheduled_at`. So the thaw does not make the whole backlog
/// hit its schedule-to-start timeout retroactively (AC4/AC5). Idempotent:
/// resuming a queue that is not paused is a `200` no-op.
pub(super) async fn resume_queue_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(queue_name): Path<String>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    const ROUTE: &str = "POST /admin/queues/{queue_name}/resume";
    let audit = audit_context(&headers, &api_state);

    // The body is optional: a bare POST resumes fleet-wide.
    let request: ResumeQueueRequest = if body.is_empty() {
        ResumeQueueRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(request) => request,
            Err(error) => {
                let summary = format!("invalid request body: {error}");
                return reject_queue_pause(
                    &api_state,
                    &audit,
                    OP_QUEUE_RESUME,
                    ROUTE,
                    &queue_name,
                    AutumnError::bad_request_msg(summary.clone()),
                    &summary,
                )
                .await;
            }
        }
    };

    let (canonical_queue, targets, mut failures) = match prepare_queue_pause_targets(
        &api_state,
        &audit,
        &queue_name,
        request.shard_id,
        OP_QUEUE_RESUME,
        ROUTE,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    let (actor, source, request_id) = audit;

    let applied =
        apply_resume_across_shards(&targets, &canonical_queue, &actor, &mut failures).await;
    let provenance = summarise_resume_provenance(&applied.per_shard);

    if !applied.any_ok {
        let summary = failures.join("; ");
        write_queue_pause_audit(
            &targets,
            &actor,
            &source,
            request_id.as_deref(),
            OP_QUEUE_RESUME,
            ROUTE,
            &canonical_queue,
            request.shard_id,
            STATUS_FAILED,
            queue_pause_audit_context(
                resume_released_audit_reason(&provenance).as_deref(),
                Some(summary.as_str()),
            )
            .as_deref(),
        )
        .await;
        return AutumnError::internal_server_error_msg(format!("queue resume failed: {summary}"))
            .into_response();
    }

    // A resume that did not reach every target shard leaves work still held on
    // the shards it missed. That is the safe direction. But an unqualified
    // success would leave an operator believing the thaw is complete, while a
    // backlog silently sits frozen. So it is surfaced with the same 207 /
    // `status` vocabulary as a partial pause.
    let partial = (!failures.is_empty()).then(|| failures.join("; "));
    // The resume DELETEs the pause row, so record what was released here. This
    // audit row and the response body are the only surviving record of it.
    let audit_context = queue_pause_audit_context(
        resume_released_audit_reason(&provenance).as_deref(),
        partial.as_deref(),
    );
    write_queue_pause_audit(
        &targets,
        &actor,
        &source,
        request_id.as_deref(),
        OP_QUEUE_RESUME,
        ROUTE,
        &canonical_queue,
        request.shard_id,
        if partial.is_some() {
            STATUS_FAILED
        } else {
            STATUS_SUCCEEDED
        },
        audit_context.as_deref(),
    )
    .await;

    resume_queue_response(&canonical_queue, &applied, &provenance, partial)
}

/// Build the `POST /admin/queues/{queue_name}/resume` response body.
///
/// Split out of the handler so the (already long) handler stays under the
/// line cap. The response shape is also worth reading on its own.
fn resume_queue_response(
    canonical_queue: &str,
    applied: &ResumeApplication,
    provenance: &ResumeProvenance,
    partial: Option<String>,
) -> axum::response::Response {
    let (status_code, ok, status) = queue_pause_partial_status(partial.as_deref());
    let mut payload = serde_json::json!({
        "ok": ok,
        "status": status,
        "queue_name": canonical_queue,
        "newly_resumed": applied.newly_resumed,
        "released_task_count": applied.released_task_count,
        "paused_duration_secs": applied.paused_duration_secs,
        // The resume DELETES the pause rows, so this is the only surviving
        // record of what was released. The summary describes the LONGEST hold.
        // That is the shard `paused_duration_secs` reports, so the two are
        // coherent. `shards` keeps every shard's own released provenance, and
        // `provenance_uniform` flags divergence (issue #619 review).
        "released_reason": provenance.released_reason,
        "released_paused_by": provenance.released_paused_by,
        "provenance_uniform": provenance.uniform(),
        "shards": provenance.shards,
    });
    queue_pause_attach_partial(&mut payload, partial);
    (status_code, Json(payload)).into_response()
}

/// `GET /admin/queues/paused` — every currently-paused queue (AC7).
///
/// Cross-shard: a shard-scoped pause lists with its `scope_shard_id`, and an
/// unreachable shard degrades the response to `partial` rather than failing the
/// whole read.
pub(super) async fn list_paused_queues_handler(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Value>, AutumnError> {
    let observations = observe_shards(&api_state, |shard_id, mut conn| async move {
        ::autumn_harvest::queue_pause::list_paused_queues(&mut conn)
            .await
            .map(|rows| {
                rows.into_iter()
                    .map(|row| (shard_id, row))
                    .collect::<Vec<_>>()
            })
            .map_err(|e| e.to_string())
    })
    .await?;

    let collected = shard_fanout::collect_fanout_rows(observations);

    // A fleet-wide pause that reached only some shards persists
    // `scope_shard_id = NULL` on the shards it reached and no row on the rest.
    // So real coverage comes from the EXPECTED shard set, not the stored intent
    // (issue #619 review).
    let expected = expected_shard_ids(&api_state);

    Ok(Json(serde_json::json!({
        "paused_queues": merge_paused_queue_rows(collected.rows, &expected),
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}
