//! The build routing page and its operator actions.

use super::common::format_timestamp;
use super::common::js_escape;
use super::common::url_encode;
use super::forms::BuildRoutingActionEcho;
use super::forms::BuildRoutingCompatForm;
use super::forms::BuildRoutingListParams;
use super::forms::BuildRoutingRetireForm;
use super::forms::BuildRoutingSetPolicyForm;
use super::forms::set_policy_failure_redirect;
use super::forms::set_policy_operation_id;
use super::forms::set_policy_ramp_id;
use super::style::STYLE;
use crate::api::HarvestApiState;
use crate::api::acquire_conn;
use crate::api::map_error;
use autumn_harvest::audit::OP_BUILD_COMPAT_DECLARE;
use autumn_harvest::audit::OP_BUILD_COMPAT_REVOKE;
use autumn_harvest::audit::OP_BUILD_POLICY_SET;
use autumn_harvest::audit::SOURCE_UI;
use autumn_harvest::audit::STATUS_FAILED;
use autumn_harvest::audit::STATUS_SUCCEEDED;
use autumn_harvest::audit::TARGET_BUILD_ROUTING;
use autumn_harvest::audit::insert_audit;
use autumn_harvest::build_routing::BuildCompatEntry;
use autumn_harvest::build_routing::BuildPolicy;
use autumn_harvest::build_routing::BuildReachability;
use autumn_harvest::build_routing::all_build_reachability;
use autumn_harvest::build_routing::declare_compat;
use autumn_harvest::build_routing::list_build_compat;
use autumn_harvest::build_routing::list_build_policies;
use autumn_harvest::build_routing::merge_reachability;
use autumn_harvest::build_routing::revoke_compat;
use autumn_harvest::build_routing::set_build_policy_with_ramp_id;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::extract::Query;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::Form;
use axum::response::IntoResponse as _;
use maud::Markup;
use maud::PreEscaped;
use maud::html;

// ---------------------------------------------------------------------------
// Build Routing UI page (issue #362)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_lines)]
pub(super) async fn list_build_routing_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Query(params): Query<BuildRoutingListParams>,
) -> Result<Markup, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let is_multi_shard = pool.iter_shards().count() > 1;
    let stale_threshold = api_state.worker_stale_threshold();

    // Fan out to every shard to read policies, compat, and reachability.
    // Policy and compat mutations go to all shards; reading from a single shard
    // can hide partial-write divergence. We merge by queue_name / (build_id,
    // compatible_with) and detect queues whose active build_id differs across shards.
    let mut shard_errors: Vec<(ShardId, String)> = Vec::new();
    let mut policy_map: std::collections::HashMap<String, BuildPolicy> =
        std::collections::HashMap::new();
    let mut diverged_queues: std::collections::HashSet<String> = std::collections::HashSet::new();
    // Per-shard presence tracking for policy and compat. Each entry is the set
    // of queue names / (build_id, compatible_with) pairs from one shard that
    // responded. It detects absent rows on healthy shards.
    let mut per_shard_policy_seen: Vec<std::collections::HashSet<String>> = Vec::new();
    let mut compat_map: std::collections::HashMap<(String, String), BuildCompatEntry> =
        std::collections::HashMap::new();
    let mut per_shard_compat_seen: Vec<std::collections::HashSet<(String, String)>> = Vec::new();
    let mut per_shard_reach: Vec<Vec<BuildReachability>> = Vec::new();

    for (shard_id, shard_pool) in pool.iter_shards() {
        match acquire_conn(shard_pool).await {
            Ok(mut conn) => {
                match list_build_policies(&mut conn).await {
                    Ok(shard_policies) => {
                        let mut seen: std::collections::HashSet<String> =
                            std::collections::HashSet::new();
                        for policy in shard_policies {
                            seen.insert(policy.queue_name.clone());
                            match policy_map.get(&policy.queue_name) {
                                Some(existing) if existing.build_id != policy.build_id => {
                                    diverged_queues.insert(policy.queue_name.clone());
                                    if policy.updated_at > existing.updated_at {
                                        policy_map.insert(policy.queue_name.clone(), policy);
                                    }
                                }
                                Some(existing) if policy.updated_at > existing.updated_at => {
                                    policy_map.insert(policy.queue_name.clone(), policy);
                                }
                                None => {
                                    policy_map.insert(policy.queue_name.clone(), policy);
                                }
                                _ => {}
                            }
                        }
                        per_shard_policy_seen.push(seen);
                    }
                    Err(e) => shard_errors.push((shard_id, e.to_string())),
                }
                match list_build_compat(&mut conn).await {
                    Ok(entries) => {
                        let mut seen: std::collections::HashSet<(String, String)> =
                            std::collections::HashSet::new();
                        for entry in entries {
                            let key = (entry.build_id.clone(), entry.compatible_with.clone());
                            seen.insert(key.clone());
                            compat_map
                                .entry(key)
                                .and_modify(|e| {
                                    if entry.declared_at > e.declared_at {
                                        *e = entry.clone();
                                    }
                                })
                                .or_insert(entry);
                        }
                        per_shard_compat_seen.push(seen);
                    }
                    Err(e) => shard_errors.push((shard_id, e.to_string())),
                }
                match all_build_reachability(&mut conn, stale_threshold).await {
                    Ok(r) => per_shard_reach.push(r),
                    Err(e) => shard_errors.push((shard_id, e.to_string())),
                }
            }
            Err(e) => shard_errors.push((shard_id, e.to_string())),
        }
    }

    // Detect absent-row policy divergence (queue on some shards, missing on others).
    if per_shard_policy_seen.len() > 1 {
        for queue_name in policy_map.keys() {
            if per_shard_policy_seen
                .iter()
                .any(|seen| !seen.contains(queue_name.as_str()))
            {
                diverged_queues.insert(queue_name.clone());
            }
        }
    }

    // Detect compat pairs present on some shards but absent on others.
    let mut diverged_compat_pairs: Vec<String> = if per_shard_compat_seen.len() > 1 {
        let mut pairs: Vec<String> = compat_map
            .keys()
            .filter(|key| {
                per_shard_compat_seen
                    .iter()
                    .any(|seen| !seen.contains(*key))
            })
            .map(|(b, c)| format!("{b} \u{2192} {c}"))
            .collect();
        pairs.sort();
        pairs
    } else {
        vec![]
    };
    diverged_compat_pairs.dedup();

    let mut policies: Vec<BuildPolicy> = policy_map.into_values().collect();
    policies.sort_by(|a, b| a.queue_name.cmp(&b.queue_name));
    let mut all_compat: Vec<BuildCompatEntry> = compat_map.into_values().collect();
    all_compat.sort_by(|a, b| {
        a.build_id
            .cmp(&b.build_id)
            .then(a.compatible_with.cmp(&b.compatible_with))
    });
    let mut diverged_list: Vec<String> = diverged_queues.into_iter().collect();
    diverged_list.sort();
    let reachability = merge_reachability(per_shard_reach);

    let shard_error_refs: Vec<(ShardId, &str)> =
        shard_errors.iter().map(|(s, e)| (*s, e.as_str())).collect();

    // Apply optional build_id filter to narrow tables for drill-down from workers/executions.
    let build_id_filter = params.build_id.as_deref().filter(|s| !s.is_empty());
    let filtered_policies: Vec<BuildPolicy> = if let Some(bid) = build_id_filter {
        policies.into_iter().filter(|p| p.build_id == bid).collect()
    } else {
        policies
    };
    let filtered_compat: Vec<BuildCompatEntry> = if let Some(bid) = build_id_filter {
        all_compat
            .into_iter()
            .filter(|e| e.build_id == bid || e.compatible_with == bid)
            .collect()
    } else {
        all_compat
    };
    let filtered_reach: Vec<BuildReachability> = if let Some(bid) = build_id_filter {
        reachability
            .into_iter()
            .filter(|r| r.build_id == bid)
            .collect()
    } else {
        reachability
    };

    let action_echo = BuildRoutingActionEcho::from(&params);
    Ok(render_build_routing_page(
        &filtered_policies,
        &filtered_compat,
        &filtered_reach,
        &shard_error_refs,
        &diverged_list,
        &diverged_compat_pairs,
        is_multi_shard,
        params.flash.as_deref(),
        build_id_filter,
        &action_echo,
    ))
}

pub(super) async fn build_routing_set_policy_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Form(form): Form<BuildRoutingSetPolicyForm>,
) -> Result<axum::response::Response, AutumnError> {
    let queue_name = form.queue_name.trim().to_string();
    let build_id = form.build_id.trim().to_string();
    let deployment_name_raw = form.deployment_name.clone().unwrap_or_default();
    // A retry of the same form reuses the operation id (issue #1814).
    let operation_id = set_policy_operation_id(form.operation_id.as_deref());
    if queue_name.is_empty() || build_id.is_empty() {
        let redirect_url = set_policy_failure_redirect(
            "queue_name and build_id must not be empty",
            &queue_name,
            &build_id,
            &deployment_name_raw,
            operation_id,
        );
        return Ok(axum::response::Redirect::to(&redirect_url).into_response());
    }
    let pool = api_state.storage_pool().map_err(map_error)?;
    let deployment_name = form.deployment_name.as_deref().filter(|s| !s.is_empty());
    // One ramp id for every shard, so a retained ramp keeps one identity.
    let ramp_id = set_policy_ramp_id(operation_id, &queue_name, &build_id, deployment_name);
    // Fan out to all shards so every shard's get_build_policy() sees the new policy
    // when evaluating assigned_build_id at workflow start time.
    let mut last_policy = None;
    let mut shard_errors: Vec<String> = Vec::new();
    for (shard_id, shard_pool) in pool.iter_shards() {
        match acquire_conn(shard_pool).await {
            Ok(mut conn) => {
                match set_build_policy_with_ramp_id(
                    &mut conn,
                    &queue_name,
                    &build_id,
                    deployment_name,
                    ramp_id,
                )
                .await
                .map_err(map_error)
                {
                    Ok(p) => last_policy = Some(p),
                    Err(e) => shard_errors.push(format!("shard {}: {e}", shard_id.as_i32())),
                }
            }
            Err(e) => shard_errors.push(format!("shard {}: {e}", shard_id.as_i32())),
        }
    }
    let audit_status = if shard_errors.is_empty() {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
        let error_summary = shard_errors.join("; ");
        let _ = insert_audit(
            &mut conn,
            &NewAuditRecord {
                actor: "ui",
                operation: OP_BUILD_POLICY_SET,
                target_type: TARGET_BUILD_ROUTING,
                target_id: Some(queue_name.as_str()),
                route_or_command: "POST /ui/build-routing/set-policy",
                request_id: None,
                idempotency_key: None,
                status: audit_status,
                error_summary: if error_summary.is_empty() {
                    None
                } else {
                    Some(error_summary.as_str())
                },
                shard_id: None,
                source: SOURCE_UI,
            },
        )
        .await;
    }
    if shard_errors.is_empty() {
        let flash = match last_policy {
            Some(p) => url_encode(&format!(
                "Build policy for queue '{}' set to '{}'",
                p.queue_name, p.build_id
            )),
            None => url_encode("No shards configured"),
        };
        return Ok(
            axum::response::Redirect::to(&format!("../build-routing?flash={flash}"))
                .into_response(),
        );
    }
    let redirect_url = set_policy_failure_redirect(
        &format!(
            "Partial failure setting build policy: {}",
            shard_errors.join("; ")
        ),
        &queue_name,
        &build_id,
        &deployment_name_raw,
        operation_id,
    );
    Ok(axum::response::Redirect::to(&redirect_url).into_response())
}

pub(super) async fn build_routing_declare_compat_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Form(form): Form<BuildRoutingCompatForm>,
) -> Result<axum::response::Response, AutumnError> {
    let build_id = form.build_id.trim().to_string();
    let compatible_with = form.compatible_with.trim().to_string();
    if build_id.is_empty() || compatible_with.is_empty() {
        let error = url_encode("build_id and compatible_with must not be empty");
        let redirect_url = format!(
            "../build-routing?compat_error={error}&compat_build_id={}&compat_compatible_with={}",
            url_encode(&build_id),
            url_encode(&compatible_with),
        );
        return Ok(axum::response::Redirect::to(&redirect_url).into_response());
    }
    let pool = api_state.storage_pool().map_err(map_error)?;
    // Fan out to all shards so load_compat_set() on each shard picks up the declaration.
    let mut last_entry = None;
    let mut shard_errors: Vec<String> = Vec::new();
    for (shard_id, shard_pool) in pool.iter_shards() {
        match acquire_conn(shard_pool).await {
            Ok(mut conn) => {
                match declare_compat(&mut conn, &build_id, &compatible_with)
                    .await
                    .map_err(map_error)
                {
                    Ok(e) => last_entry = Some(e),
                    Err(e) => shard_errors.push(format!("shard {}: {e}", shard_id.as_i32())),
                }
            }
            Err(e) => shard_errors.push(format!("shard {}: {e}", shard_id.as_i32())),
        }
    }
    let audit_status = if shard_errors.is_empty() {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
        let error_summary = shard_errors.join("; ");
        let target = format!("{build_id}→{compatible_with}");
        let _ = insert_audit(
            &mut conn,
            &NewAuditRecord {
                actor: "ui",
                operation: OP_BUILD_COMPAT_DECLARE,
                target_type: TARGET_BUILD_ROUTING,
                target_id: Some(target.as_str()),
                route_or_command: "POST /ui/build-routing/declare-compat",
                request_id: None,
                idempotency_key: None,
                status: audit_status,
                error_summary: if error_summary.is_empty() {
                    None
                } else {
                    Some(error_summary.as_str())
                },
                shard_id: None,
                source: SOURCE_UI,
            },
        )
        .await;
    }
    if shard_errors.is_empty() {
        let flash = match last_entry {
            Some(e) => url_encode(&format!(
                "Declared: '{}' compatible with '{}'",
                e.build_id, e.compatible_with
            )),
            None => url_encode("No shards configured"),
        };
        return Ok(
            axum::response::Redirect::to(&format!("../build-routing?flash={flash}"))
                .into_response(),
        );
    }
    let error = url_encode(&format!(
        "Partial failure declaring compat: {}",
        shard_errors.join("; ")
    ));
    let redirect_url = format!(
        "../build-routing?compat_error={error}&compat_build_id={}&compat_compatible_with={}",
        url_encode(&build_id),
        url_encode(&compatible_with),
    );
    Ok(axum::response::Redirect::to(&redirect_url).into_response())
}

pub(super) async fn build_routing_revoke_compat_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Form(form): Form<BuildRoutingCompatForm>,
) -> Result<axum::response::Response, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    // Fan out revoke to all shards; collect errors rather than aborting.
    let mut any_revoked = false;
    let mut shard_errors: Vec<String> = Vec::new();
    for (shard_id, shard_pool) in pool.iter_shards() {
        match acquire_conn(shard_pool).await {
            Ok(mut conn) => {
                match revoke_compat(&mut conn, form.build_id.trim(), form.compatible_with.trim())
                    .await
                    .map_err(map_error)
                {
                    Ok(r) => any_revoked |= r,
                    Err(e) => shard_errors.push(format!("shard {}: {e}", shard_id.as_i32())),
                }
            }
            Err(e) => shard_errors.push(format!("shard {}: {e}", shard_id.as_i32())),
        }
    }
    let audit_status = if shard_errors.is_empty() {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
        let error_summary = shard_errors.join("; ");
        let target = format!("{}→{}", form.build_id.trim(), form.compatible_with.trim());
        let _ = insert_audit(
            &mut conn,
            &NewAuditRecord {
                actor: "ui",
                operation: OP_BUILD_COMPAT_REVOKE,
                target_type: TARGET_BUILD_ROUTING,
                target_id: Some(target.as_str()),
                route_or_command: "POST /ui/build-routing/revoke-compat",
                request_id: None,
                idempotency_key: None,
                status: audit_status,
                error_summary: if error_summary.is_empty() {
                    None
                } else {
                    Some(error_summary.as_str())
                },
                shard_id: None,
                source: SOURCE_UI,
            },
        )
        .await;
    }
    let flash = if !shard_errors.is_empty() {
        url_encode(&format!(
            "Partial failure revoking compat: {}",
            shard_errors.join("; ")
        ))
    } else if any_revoked {
        url_encode(&format!(
            "Revoked compatibility: '{}' → '{}'",
            form.build_id, form.compatible_with
        ))
    } else {
        url_encode(&format!(
            "No compatibility declaration found for '{}' → '{}'",
            form.build_id, form.compatible_with
        ))
    };
    Ok(axum::response::Redirect::to(&format!("../build-routing?flash={flash}")).into_response())
}

pub(super) async fn build_routing_retire_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Form(form): Form<BuildRoutingRetireForm>,
) -> Result<axum::response::Response, AutumnError> {
    if form.build_id.trim().is_empty() {
        let flash = url_encode("build_id must not be empty");
        return Ok(
            axum::response::Redirect::to(&format!("../build-routing?flash={flash}"))
                .into_response(),
        );
    }
    let pool = api_state.storage_pool().map_err(map_error)?;
    let stale_threshold = api_state.worker_stale_threshold();

    // Check reachability across all shards before allowing retire. Any shard
    // error propagates immediately — silently skipping a shard could allow
    // retire when that shard still has active executions.
    let mut per_shard_reach: Vec<Vec<BuildReachability>> = Vec::new();
    for (_, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let r = all_build_reachability(&mut conn, stale_threshold)
            .await
            .map_err(map_error)?;
        per_shard_reach.push(r);
    }
    let merged = merge_reachability(per_shard_reach);
    let build_reach = merged.iter().find(|r| r.build_id == form.build_id.trim());

    let flash = match build_reach {
        Some(r) if !r.safe_to_retire => url_encode(&format!(
            "Cannot retire build '{}': {} open executions, {} pending tasks remain",
            form.build_id, r.open_executions, r.pending_tasks
        )),
        _ => {
            // Build is safe to retire (or not found, meaning nothing is running on it).
            // The retire action itself is a no-op at the DB level — the operator
            // removes their old workers out-of-band. We surface a confirmation message.
            url_encode(&format!(
                "Build '{}' is safe to retire — no open executions or pending tasks remain. \
                 You may now stop all workers running this build.",
                form.build_id.trim()
            ))
        }
    };
    Ok(axum::response::Redirect::to(&format!("../build-routing?flash={flash}")).into_response())
}

#[allow(clippy::too_many_arguments)]
fn render_build_policies_card(policies: &[BuildPolicy]) -> Markup {
    html! {
        div.card {
            h3 { "Build Policies" }
            @if policies.is_empty() {
                p.empty { "No build policies registered." }
            } @else {
                table {
                    thead { tr { th { "Queue" } th { "Active Build ID" } th { "Deployment" } th { "Last Updated" } } }
                    tbody {
                        @for policy in policies {
                            tr {
                                td { code { (policy.queue_name.clone()) } }
                                td { code { (policy.build_id.clone()) } }
                                td {
                                    @if let Some(ref dep) = policy.deployment_name {
                                        code { (dep) }
                                    } @else {
                                        span style="color:#94a3b8" { "—" }
                                    }
                                }
                                td { (format_timestamp(Some(policy.updated_at))) }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn render_build_reachability_card(reachability: &[BuildReachability]) -> Markup {
    html! {
        div.card {
            h3 { "Build Reachability" }
            @if reachability.is_empty() {
                p.empty { "No build-tagged executions or workers found." }
            } @else {
                table {
                    thead { tr { th { "Build ID" } th { "Open Executions" } th { "Pending Tasks" } th { "Active Workers" } th { "Stale Workers" } th { "Status" } th { "Actions" } } }
                    tbody {
                        @for r in reachability {
                            @let status_color = if r.safe_to_retire { "#166534" } else { "#991b1b" };
                            @let status_bg = if r.safe_to_retire { "#dcfce7" } else { "#fee2e2" };
                            @let status_label = if r.safe_to_retire { "✓ Safe to retire" } else { "⚠ In use" };
                            tr {
                                td { code { (r.build_id.clone()) } }
                                td { (r.open_executions) }
                                td { (r.pending_tasks) }
                                td { (r.active_workers) }
                                td { (r.stale_workers) }
                                td {
                                    span style={ "background:" (status_bg) ";color:" (status_color) ";padding:2px 8px;border-radius:999px;font-size:11px;font-weight:600" } {
                                        (status_label)
                                    }
                                }
                                td {
                                    @if r.safe_to_retire {
                                        form method="post" action="build-routing/retire"
                                              onsubmit={ "return confirm('Confirm retirement of build " (js_escape(&r.build_id)) "? All workers running this build should be stopped after confirmation.')" }
                                              style="margin:0" {
                                            input type="hidden" name="build_id" value=(r.build_id.clone());
                                            button.danger type="submit"
                                                style="background:#166534;color:#dcfce7;border:0;border-radius:6px;padding:4px 10px;font-size:11px;cursor:pointer" {
                                                "Retire"
                                            }
                                        }
                                    } @else {
                                        span style="color:#94a3b8;font-size:12px" { "Not yet safe" }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn render_compat_card(all_compat: &[BuildCompatEntry]) -> Markup {
    html! {
        div.card {
            h3 { "Compatibility Declarations" }
            p style="color:#94a3b8;font-size:12px;margin-bottom:12px" {
                "Workers running build " strong { "A" } " can claim tasks assigned to build " strong { "B" }
                " when a declaration " code { "A → B" } " exists here."
            }
            @if all_compat.is_empty() {
                p.empty { "No compatibility declarations. Workers only claim tasks assigned to their own build." }
            } @else {
                table {
                    thead { tr { th { "Worker Build (A)" } th { "Compatible With (B)" } th { "Declared" } th { "Actions" } } }
                    tbody {
                        @for entry in all_compat {
                            tr {
                                td { code { (entry.build_id.clone()) } }
                                td { code { (entry.compatible_with.clone()) } }
                                td { (format_timestamp(Some(entry.declared_at))) }
                                td {
                                    form method="post" action="build-routing/revoke-compat"
                                          onsubmit={ "return confirm('Revoke compatibility: " (js_escape(&entry.build_id)) " → " (js_escape(&entry.compatible_with)) "?')" }
                                          style="margin:0" {
                                        input type="hidden" name="build_id" value=(entry.build_id.clone());
                                        input type="hidden" name="compatible_with" value=(entry.compatible_with.clone());
                                        button type="submit"
                                            style="background:#450a0a;color:#fca5a5;border:1px solid #991b1b;border-radius:6px;padding:3px 8px;font-size:11px;cursor:pointer" {
                                            "Revoke"
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn render_build_routing_action_forms(echo: &BuildRoutingActionEcho) -> Markup {
    let input_style = "display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-size:12px";
    let btn_style = "background:#2563eb;color:#fff;border:0;border-radius:6px;padding:8px 14px;font-size:13px;cursor:pointer;align-self:flex-start";
    let label_style = "font-size:12px;color:#94a3b8";
    let set_policy_queue_name = echo.set_policy_queue_name.as_deref().unwrap_or_default();
    let set_policy_build_id = echo.set_policy_build_id.as_deref().unwrap_or_default();
    let set_policy_deployment_name = echo
        .set_policy_deployment_name
        .as_deref()
        .unwrap_or_default();
    let operation_id = set_policy_operation_id(echo.set_policy_operation_id.as_deref());
    let compat_build_id = echo.compat_build_id.as_deref().unwrap_or_default();
    let compat_compatible_with = echo.compat_compatible_with.as_deref().unwrap_or_default();
    html! {
        div style="display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-top:16px" {
            div.card {
                h3 style="margin-top:0" { "Set Build Policy" }
                p style="color:#94a3b8;font-size:12px;margin-bottom:12px" {
                    "Sets which build ID is assigned to new workflow starts on a queue. "
                    "Does not affect in-flight executions."
                }
                @if let Some(error) = &echo.set_policy_error {
                    p.field-error role="alert" tabindex="-1" autofocus style="margin:0 0 10px" { (error) }
                }
                form method="post" action="build-routing/set-policy"
                      style="display:flex;flex-direction:column;gap:10px" {
                    input type="hidden" name="operation_id" value=(operation_id);
                    label style=(label_style) { "Queue name"
                        input type="text" name="queue_name" required placeholder="e.g. default" style=(input_style) value=(set_policy_queue_name);
                    }
                    label style=(label_style) { "Build ID"
                        input type="text" name="build_id" required placeholder="e.g. sha-abc123" style=(input_style) value=(set_policy_build_id);
                    }
                    label style=(label_style) { "Deployment name (optional)"
                        input type="text" name="deployment_name" placeholder="e.g. prod-v2" style=(input_style) value=(set_policy_deployment_name);
                    }
                    button type="submit" style=(btn_style)
                        onclick="return confirm('Set build policy? New executions on this queue will use the specified build ID.')" {
                        "Set Policy"
                    }
                }
            }
            div.card {
                h3 style="margin-top:0" { "Declare Compatibility" }
                p style="color:#94a3b8;font-size:12px;margin-bottom:12px" {
                    "Declares that workers running build " strong { "A" }
                    " can safely replay histories assigned to build " strong { "B" }
                    ". Only declare after replay tests confirm safety."
                }
                @if let Some(error) = &echo.compat_error {
                    p.field-error role="alert" tabindex="-1" autofocus style="margin:0 0 10px" { (error) }
                }
                form method="post" action="build-routing/declare-compat"
                      style="display:flex;flex-direction:column;gap:10px" {
                    label style=(label_style) { "Worker build (A)"
                        input type="text" name="build_id" required placeholder="e.g. sha-new" style=(input_style) value=(compat_build_id);
                    }
                    label style=(label_style) { "Compatible with (B)"
                        input type="text" name="compatible_with" required placeholder="e.g. sha-old" style=(input_style) value=(compat_compatible_with);
                    }
                    button type="submit" style=(btn_style)
                        onclick="return confirm('Declare compatibility? Ensure replay tests have confirmed the new build can handle histories from the old build.')" {
                        "Declare"
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn render_build_routing_page(
    policies: &[BuildPolicy],
    all_compat: &[BuildCompatEntry],
    reachability: &[BuildReachability],
    shard_errors: &[(ShardId, &str)],
    diverged_queues: &[String],
    diverged_compat_pairs: &[String],
    is_multi_shard: bool,
    flash: Option<&str>,
    build_id_filter: Option<&str>,
    action_echo: &BuildRoutingActionEcho,
) -> Markup {
    let is_empty = policies.is_empty() && reachability.is_empty() && all_compat.is_empty();

    let body = html! {
        h2 { "Build Routing" }

        @if let Some(bid) = build_id_filter {
            div style="background:#1e293b;border:1px solid #334155;border-radius:8px;padding:10px 14px;margin-bottom:12px;font-size:12px;color:#94a3b8" {
                "Filtered to build " code style="color:#e2e8f0" { (bid) }
                " · "
                a href="build-routing" style="color:#60a5fa" { "Show all builds" }
            }
        }

        @if let Some(msg) = flash {
            div.flash role="status" tabindex="-1" autofocus { (msg) }
        }

        @if !diverged_queues.is_empty() {
            div style="background:#431407;border:1px solid #ea580c;border-radius:8px;padding:10px 14px;margin-bottom:12px;font-size:13px;color:#fed7aa" {
                strong { "Policy divergence detected" }
                " — the following queues have different active build IDs across shards, "
                "indicating a partial write failure. Re-apply the policy to resync: "
                @for (i, q) in diverged_queues.iter().enumerate() {
                    @if i > 0 { ", " }
                    code style="color:#fdba74" { (q) }
                }
            }
        }

        @if !diverged_compat_pairs.is_empty() {
            div style="background:#431407;border:1px solid #ea580c;border-radius:8px;padding:10px 14px;margin-bottom:12px;font-size:13px;color:#fed7aa" {
                strong { "Compat divergence detected" }
                " — the following pairs are declared on some shards but missing on others. "
                "Re-declare each pair to resync: "
                @for (i, pair) in diverged_compat_pairs.iter().enumerate() {
                    @if i > 0 { ", " }
                    code style="color:#fdba74" { (pair) }
                }
            }
        }

        @for (shard_id, error) in shard_errors {
            div.shard-error {
                @if is_multi_shard {
                    strong { "Shard " (shard_id.as_i32()) " error: " }
                } @else {
                    strong { "Shard error: " }
                }
                (error)
            }
        }

        @if is_empty && shard_errors.is_empty() {
            div.card {
                @if build_id_filter.is_some() {
                    h3 { "No results" }
                    p style="color:#94a3b8;font-size:13px;line-height:1.6" {
                        "No policies, reachability entries, or compat declarations match the active filter. "
                        "The build may not exist or may already be retired."
                    }
                } @else {
                    h3 { "No build routing configured" }
                    p style="color:#94a3b8;font-size:13px;line-height:1.6" {
                        "No build policies have been set and no executions carry a build tag. "
                        "Build routing is inactive — all workers can claim any task."
                    }
                    p style="color:#94a3b8;font-size:13px" {
                        "To start a rolling deploy, follow the operator playbook in "
                        code { "docs/runbooks/safe-deploy.md" }
                        "."
                    }
                }
            }
        } @else {
            (render_build_policies_card(policies))
            (render_build_reachability_card(reachability))
            (render_compat_card(all_compat))
        }

        (render_build_routing_action_forms(action_echo))
    };

    layout_build_routing("Build Routing · Vantage", &body, None)
}

pub(super) fn layout_build_routing(title: &str, body: &Markup, refresh: Option<u64>) -> Markup {
    html! {
        (PreEscaped("<!DOCTYPE html>"))
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width,initial-scale=1";
                @if let Some(secs) = refresh {
                    meta http-equiv="refresh" content=(secs);
                }
                title { (title) }
                style { (PreEscaped(STYLE)) }
            }
            body {
                header {
                    h1 {
                        a href="workflows" { "🔭 Vantage" }
                        span.subtitle { "Harvest dashboard" }
                    }
                    nav {
                        a href="workflows" { "Workflows" }
                        a href="workers" { "Workers" }
                        a href="schedules" { "Schedules" }
                        a href="dead-letters" { "Dead Letters" }
                        a.active href="build-routing" { "Build Routing" }
                    }
                }
                main { (body) }
                footer { "Operational dashboard — autumn-harvest" }
            }
        }
    }
}
