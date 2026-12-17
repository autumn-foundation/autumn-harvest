//! Quota routes.

use super::db_access::acquire_conn;
use super::errors::map_error;
use super::list_query::observe_shards;
use super::state::HarvestApiState;
use crate::shard_fanout;
use autumn_harvest::worker::HandlerRegistry;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::{Extension, Json};
use serde_json::Value;

/// `GET /admin/quotas` — usage-vs-limit per resolved `(workflow_name, quota_key)` pair.
///
/// Cross-shard and `shard_fanout`-based, like every other sensitive per-key admin read
/// (`/admin/concurrency`, `/admin/debounce`, `/admin/start-throttle`). An unreachable shard
/// degrades the response to `partial`/`unavailable` and never fails the whole read with a `500`.
///
/// **Quota enforcement is shard-LOCAL by design.** Unlike a fleet-wide pause, the SAME
/// `(workflow_name, quota_key)` pair can carry genuinely independent usage on every shard that a
/// tenant's traffic lands on. Shard routing hashes on `workflow_id`, not the quota key. So the
/// effective cap across the fleet is `per-shard-limit × shards touched`. The response therefore
/// does NOT collapse a key's shards into one count. It sums them for a fleet-wide-total convenience
/// field, like the cross-shard sum of `/admin/concurrency`. It also always lists the full per-shard
/// breakdown. An operator can then see exactly which shard(s) a tenant is capped on.
///
/// `limits` holds the effective caps, after the operator override. `code_limits` and `override`
/// show where each cap comes from. `workflow_types` lists each type with an admission cap, so an
/// override shows before its type has usage.
pub(super) async fn list_quotas_handler(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Value>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;

    let observations = observe_shards(&api_state, |shard_id, mut conn| async move {
        ::autumn_harvest::quota::list_quota_usage(&mut conn)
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
    let default_shard = api_state
        .storage_pool()
        .map_err(map_error)?
        .default_shard()
        .as_i32();
    let default_down = collected
        .unavailable_shards
        .iter()
        .any(|shard| shard.shard_id == default_shard);
    let (overrides, source) =
        load_quota_overrides(&api_state, &runtime.registry, default_down).await;

    let registry = &runtime.registry;
    let policy_of = |name: &str| -> Option<::autumn_harvest::quota::QuotaPolicy> {
        registry.workflows.get(name).and_then(|info| info.quota)
    };
    Ok(Json(serde_json::json!({
        "quotas": merge_quota_rows(collected.rows, &policy_of, &overrides),
        "workflow_types": quota_workflow_types(registry.workflows.keys(), &policy_of, &overrides),
        "override_source": source,
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}

/// The stored quota override of one type, as `GET /admin/quotas` names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaOverrideView {
    pub(super) limits: ::autumn_harvest::quota::QuotaLimits,
    pub(super) reason: Option<String>,
    pub(super) updated_by: Option<String>,
    pub(super) updated_at: Option<jiff::Timestamp>,
}

/// The stored quota overrides, by type, and their source.
///
/// The read takes the table on the default shard, so the view never shows a
/// stale override. The source is then `table`. When that read fails, the
/// view takes the cache of this process, which is what this process
/// enforces. The source is then `cache`, and the cache holds no reason,
/// actor or time. `default_down` skips the read when the usage fan-out could
/// not reach the default shard, so the request waits for it only once.
async fn load_quota_overrides(
    api_state: &HarvestApiState,
    registry: &HandlerRegistry,
    default_down: bool,
) -> (QuotaOverrides, &'static str) {
    let stored = async {
        if default_down {
            return Err("the default shard is unavailable".to_string());
        }
        let pool = api_state.storage_pool().map_err(|e| e.to_string())?;
        let mut conn = acquire_conn(pool.default_pool())
            .await
            .map_err(|e| format!("{e:?}"))?;
        ::autumn_harvest::run_defaults::load_run_default_overrides(&mut conn)
            .await
            .map_err(|e| e.to_string())
    }
    .await;
    quota_overrides_or_cache(stored, || {
        cached_quota_overrides(registry.workflows.keys(), registry.run_defaults())
    })
}

/// The quota overrides of `GET /admin/quotas`, by type.
pub type QuotaOverrides = std::collections::HashMap<String, QuotaOverrideView>;

/// The quota overrides of the stored rows, or of the cache when the read
/// failed, with their source.
///
/// Both backends choose the source with this step. A read that worked
/// gives `table`. A failed read logs its reason and gives `cache`.
pub fn quota_overrides_or_cache(
    stored: Result<Vec<::autumn_harvest::run_defaults::RunDefaultOverride>, String>,
    cached: impl FnOnce() -> QuotaOverrides,
) -> (QuotaOverrides, &'static str) {
    match stored {
        Ok(rows) => {
            let overrides = rows
                .into_iter()
                .filter(|row| !row.fields.quota.is_empty())
                .map(|row| {
                    let view = QuotaOverrideView {
                        limits: row.fields.quota,
                        reason: row.reason,
                        updated_by: Some(row.updated_by),
                        updated_at: Some(row.updated_at),
                    };
                    (row.workflow_name, view)
                })
                .collect();
            (overrides, "table")
        }
        Err(reason) => {
            tracing::warn!(
                reason,
                "GET /admin/quotas could not read the stored overrides; it shows the cache"
            );
            (cached(), "cache")
        }
    }
}

/// The quota overrides in `cache`, for each type of `names`. The cache
/// holds no reason, actor or time.
pub fn cached_quota_overrides<'a>(
    names: impl IntoIterator<Item = &'a String>,
    cache: &::autumn_harvest::run_defaults::RunDefaultsCache,
) -> QuotaOverrides {
    names
        .into_iter()
        .filter_map(|name| {
            let fields = cache.get(name)?;
            (!fields.quota.is_empty()).then(|| {
                let view = QuotaOverrideView {
                    limits: fields.quota,
                    reason: None,
                    updated_by: None,
                    updated_at: None,
                };
                (name.clone(), view)
            })
        })
        .collect()
}

/// The `limits`, `code_limits` and `override` of one type.
///
/// `limits` follows the same rule as admission. Each cap of the override replaces the code cap. A
/// type with no admission cap keeps its code caps. A type with no quota policy reports null caps.
/// `override.applies` is `false` when the type has no admission cap, so the override changes
/// nothing.
pub fn quota_limit_fields(
    policy: Option<::autumn_harvest::quota::QuotaPolicy>,
    stored: Option<&QuotaOverrideView>,
) -> serde_json::Map<String, Value> {
    use ::autumn_harvest::quota::QuotaLimits;
    let caps = |limits: QuotaLimits| serde_json::to_value(limits).unwrap_or(Value::Null);
    let code = policy.map(|p| QuotaLimits::of(&p)).unwrap_or_default();
    let effective = match (policy, stored) {
        (Some(policy), Some(stored)) => QuotaLimits::of(&stored.limits.apply(policy)),
        _ => code,
    };
    let applies = policy.is_some_and(|p| p.has_any_cap());
    let named = stored.map_or(Value::Null, |stored| {
        let mut view = caps(stored.limits);
        view["applies"] = serde_json::json!(applies);
        view["reason"] = serde_json::json!(stored.reason);
        view["updated_by"] = serde_json::json!(stored.updated_by);
        view["updated_at"] = serde_json::json!(stored.updated_at);
        view
    });
    let mut fields = serde_json::Map::new();
    fields.insert("limits".to_string(), caps(effective));
    fields.insert("code_limits".to_string(), caps(code));
    fields.insert("override".to_string(), named);
    fields
}

/// Each type of `names` with a quota admission cap, by name.
///
/// `policy_of` gives the registered quota policy of a type.
pub fn quota_workflow_types<'a>(
    names: impl IntoIterator<Item = &'a String>,
    policy_of: &dyn Fn(&str) -> Option<::autumn_harvest::quota::QuotaPolicy>,
    overrides: &QuotaOverrides,
) -> Vec<Value> {
    let mut names: Vec<&String> = names
        .into_iter()
        .filter(|name| policy_of(name).is_some_and(|p| p.has_any_cap()))
        .collect();
    names.sort();
    names
        .into_iter()
        .map(|name| {
            let policy = policy_of(name);
            let mut entry = quota_limit_fields(policy, overrides.get(name));
            entry.insert("workflow_name".to_string(), serde_json::json!(name));
            Value::Object(entry)
        })
        .collect()
}

/// Merge per-shard quota usage rows into one entry per `(workflow_name, quota_key)` pair, summing
/// for a fleet-wide total while preserving each shard's own count.
///
/// The declared `limits` resolve from the CURRENT registered `WorkflowInfo.quota` for
/// `workflow_name`. They are never persisted with the usage rows. So a policy edited after a key
/// accrued usage is reported against the live policy, not a stale snapshot. The operator override
/// then applies, as at admission. `policy_of` gives the registered quota
/// policy of a type.
pub fn merge_quota_rows(
    rows: Vec<(i32, ::autumn_harvest::quota::QuotaKeyUsage)>,
    policy_of: &dyn Fn(&str) -> Option<::autumn_harvest::quota::QuotaPolicy>,
    overrides: &QuotaOverrides,
) -> Vec<Value> {
    let mut by_key: std::collections::BTreeMap<
        (String, String),
        Vec<(i32, ::autumn_harvest::quota::QuotaKeyUsage)>,
    > = std::collections::BTreeMap::new();
    for (shard_id, row) in rows {
        by_key
            .entry((row.workflow_name.clone(), row.quota_key.clone()))
            .or_default()
            .push((shard_id, row));
    }

    by_key
        .into_values()
        .map(|mut shard_rows| {
            shard_rows.sort_by_key(|(shard_id, _)| *shard_id);
            let (workflow_name, quota_key) = {
                let first = &shard_rows[0].1;
                (first.workflow_name.clone(), first.quota_key.clone())
            };

            let total_active: i64 = shard_rows.iter().map(|(_, r)| r.active_executions).sum();
            let total_history_bytes: i64 = shard_rows.iter().map(|(_, r)| r.history_bytes).sum();
            let total_dead_letters: i64 = shard_rows.iter().map(|(_, r)| r.dead_letters).sum();

            let policy = policy_of(&workflow_name);

            let mut entry = serde_json::Map::new();
            entry.insert(
                "workflow_name".to_string(),
                serde_json::json!(workflow_name),
            );
            entry.insert("quota_key".to_string(), serde_json::json!(quota_key));
            entry.insert(
                "usage".to_string(),
                serde_json::json!({
                    "active_executions": total_active,
                    "history_bytes": total_history_bytes,
                    "dead_letters": total_dead_letters,
                }),
            );
            entry.extend(quota_limit_fields(policy, overrides.get(&workflow_name)));
            entry.insert(
                "shards".to_string(),
                shard_rows
                    .iter()
                    .map(|(shard_id, row)| {
                        serde_json::json!({
                            "shard_id": shard_id,
                            "active_executions": row.active_executions,
                            "history_bytes": row.history_bytes,
                            "dead_letters": row.dead_letters,
                        })
                    })
                    .collect::<Vec<_>>()
                    .into(),
            );
            Value::Object(entry)
        })
        .collect()
}
