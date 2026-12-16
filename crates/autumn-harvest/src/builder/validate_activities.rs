//! Build-time checks of activity timeouts, concurrency keys and rate limits.

use std::time::Duration;

use crate::info::ActivityInfo;

use super::error::{FloatEq, HarvestBuilderError};

/// Warn when this worker heartbeats more slowly than the fleet-wide liveness
/// window its peers judge it by (issue #804).
///
/// Nothing in `harvest_workers` records a worker's cadence. So the
/// capability-miss fleet lookup cannot ask "is this row fresh *for the worker
/// that wrote it*". It applies one fleet-wide window
/// ([`crate::worker::CAPABILITY_MISS_MIN_FLEET_STALE_SECS`]) to every row.
/// A worker configured past
/// [`crate::worker::MAX_SUPPORTED_HEARTBEAT_INTERVAL_FOR_FLEET_LIVENESS`] can
/// look dead to a peer while it is healthy. The peer then omits it from the
/// fleet that decides whether "no capable worker is live" is true.
///
/// A warning rather than a rejection: an existing deployment with a slow
/// cadence must keep booting. The degenerate slot-tuner band and
/// `queue_weights` take the same warn-never-error posture. The consequence is
/// confined to one escalation bound. The distinct-worker bound and the
/// absolute ceiling are unaffected.
///
/// Returns whether the warning fired so the decision is testable without a
/// tracing subscriber.
#[cfg(feature = "db")]
pub(super) fn warn_if_heartbeat_outruns_fleet_liveness(interval: Duration) -> bool {
    let ceiling = crate::worker::MAX_SUPPORTED_HEARTBEAT_INTERVAL_FOR_FLEET_LIVENESS;
    if interval <= ceiling {
        return false;
    }
    tracing::warn!(
        worker_heartbeat_interval_secs = interval.as_secs(),
        supported_ceiling_secs = ceiling.as_secs(),
        "harvest: worker_heartbeat_interval exceeds the cadence the capability-miss fleet \
         lookup can vouch for (issue #804); a peer may treat this worker as dead while it is \
         healthy and escalate a task this worker could have run. Lower the interval, or accept \
         that the configured-total redelivery bound may fire early for this fleet."
    );
    true
}

/// Name each regular activity type that declares no attempt bound (issue #1808).
///
/// These are the types that the default `start_to_close` governs. See
/// [`ActivityInfo::declares_attempt_bound`]. The local cap always bounds a
/// local activity. The registry keeps the last registration of a name, so
/// this function does too.
pub(super) fn activities_without_timeout(activities: &[ActivityInfo]) -> Vec<&'static str> {
    let mut last: Vec<&ActivityInfo> = Vec::new();
    for activity in activities {
        last.retain(|seen| seen.name != activity.name);
        last.push(activity);
    }
    last.into_iter()
        .filter(|a| !a.is_local && !a.declares_attempt_bound())
        .map(|a| a.name)
        .collect()
}

/// Log one startup warning that names activity types with no bound (issue #1808).
///
/// With a default timeout, the default stops each attempt of these types. With
/// no default, an attempt can run forever and hold a worker slot. The warning
/// never blocks the build.
pub(super) fn warn_on_activities_without_timeout(
    names: &[&str],
    default_start_to_close: Option<Duration>,
) {
    if names.is_empty() {
        return;
    }
    let activity_types = names.join(", ");
    if let Some(default) = default_start_to_close {
        tracing::warn!(
            activity_types = %activity_types,
            default_activity_start_to_close = ?default,
            "harvest: these activity types declare no start_to_close, schedule_to_close or \
             heartbeat_timeout (issue #1808). The default activity start_to_close fails each \
             attempt that runs longer. Set #[activity(start_to_close = \"...\")] on each type."
        );
    } else {
        tracing::warn!(
            activity_types = %activity_types,
            "harvest: these activity types declare no start_to_close, schedule_to_close or \
             heartbeat_timeout (issue #1808). The default activity start_to_close is off, so an \
             attempt can run forever and hold a worker slot. Set \
             #[activity(start_to_close = \"...\")] on each type."
        );
    }
}

/// Entry in the concurrency-key deduplication map.
struct ConcurrencyKeyEntry {
    first_cap: u32,
    contributors: Vec<(String, u32)>,
}

/// Verify that all activities sharing a `concurrency_key` agree on
/// `max_concurrent`. Fails fast with [`HarvestBuilderError::ConcurrencyKeyMismatch`]
/// if any disagreement is found.
pub(super) fn validate_concurrency_keys(
    activities: &[crate::info::ActivityInfo],
) -> Result<(), HarvestBuilderError> {
    use std::collections::HashMap;

    let mut seen: HashMap<&str, ConcurrencyKeyEntry> = HashMap::new();

    for activity in activities {
        // max_concurrent = 0 makes the cap predicate always-true, permanently
        // deferring every task for that activity. Reject at build time.
        if activity.max_concurrent == Some(0) {
            return Err(HarvestBuilderError::ZeroConcurrencyCap {
                activity: activity.name.to_string(),
            });
        }

        // concurrency_key without max_concurrent silently bypasses the cap — reject it.
        if let (Some(key), None) = (activity.concurrency_key, activity.max_concurrent) {
            return Err(HarvestBuilderError::ConcurrencyKeyWithoutCap {
                activity: activity.name.to_string(),
                key: key.to_string(),
            });
        }

        // Activities with max_concurrent but no explicit concurrency_key use the
        // activity name as the effective key at runtime (persist_scheduled_activity
        // defaults it). Include them in the cross-activity cap consistency check.
        let Some(cap) = activity.max_concurrent else {
            continue;
        };
        let effective_key: &str = activity.concurrency_key.unwrap_or(activity.name);
        let entry = seen
            .entry(effective_key)
            .or_insert_with(|| ConcurrencyKeyEntry {
                first_cap: cap,
                contributors: Vec::new(),
            });
        entry.contributors.push((activity.name.to_string(), cap));

        if entry.first_cap != cap {
            return Err(HarvestBuilderError::ConcurrencyKeyMismatch {
                key: effective_key.to_string(),
                activities: entry.contributors.clone(),
            });
        }
    }

    Ok(())
}

struct RateLimitKeyEntry {
    first_rps: f64,
    first_burst: f64,
    contributors: Vec<(String, f64, Option<f64>)>,
}

/// Reject an activity whose `rate_limit_rps` or `rate_limit_burst` is not
/// finite and strictly greater than zero (issue #699), or whose effective
/// burst is below one token.
///
/// Applies to static AND dynamic rate limits. The `#[activity]` macro rejects
/// `n <= 0.0` at parse time. A hand-built `ActivityInfo` in a direct
/// `HandlerRegistry` bypasses the macro. A non-positive or non-finite rps
/// yields a `burst = tokens = 0` bucket whose gate never reaches one token.
/// That wedges every scheduled activity on that bucket permanently. This check
/// also rejects `NaN`/`±inf`, which `n <= 0.0` alone lets through.
fn check_rate_limit_positive(
    activity: &crate::info::ActivityInfo,
) -> Result<(), HarvestBuilderError> {
    if let Some(rps) = activity.rate_limit_rps
        && (!rps.is_finite() || rps <= 0.0)
    {
        return Err(HarvestBuilderError::RateLimitRateNotPositive {
            activity: activity.name.to_string(),
            field: "rate_limit_rps",
        });
    }
    if let Some(burst) = activity.rate_limit_burst
        && (!burst.is_finite() || burst <= 0.0)
    {
        return Err(HarvestBuilderError::RateLimitRateNotPositive {
            activity: activity.name.to_string(),
            field: "rate_limit_burst",
        });
    }
    // A claim debits one whole token, and the burst caps the balance. So a
    // burst below one never admits a task. The burst defaults to the rate.
    if let Some(rps) = activity.rate_limit_rps
        && activity.rate_limit_burst.unwrap_or(rps) < 1.0
    {
        return Err(HarvestBuilderError::RateLimitBurstBelowOne {
            activity: activity.name.to_string(),
        });
    }
    Ok(())
}

/// Bucket-key namespaces reserved against a static `rate_limit_key`.
///
/// Mirrors `crate::queue::UNBOUNDED_RATE_LIMIT_KEY_PREFIXES`. The `queue`
/// module is `db`-gated, but this validation runs in every build. So
/// `reserved_prefixes_match_the_collectable_families` in `queue.rs` keeps the
/// two in step, not a shared constant.
pub const RESERVED_RATE_LIMIT_KEY_PREFIXES: [&str; 2] = ["dyn-rate:", "start-throttle:"];

/// Validate every activity's rate-limit configuration (issue #699).
///
/// This is the single, comprehensive rate-limit gate. It is called from
/// `HarvestBuilder::try_build` (the builder path) **and** from
/// `Worker::new` (the direct-`HandlerRegistry` / worker-startup
/// path). So a worker constructed without the builder still fails loud, once,
/// before its poll loop and first enqueue. It does not slip an invalid config
/// past the piecemeal schedule-time guards in `persist_scheduled_activities`
/// (issue #699). The `SQLite` runtime calls it for each registered activity.
///
/// Checks, per activity:
/// - a dynamic `rate_limit(key = …)` on a **local** activity. Local activities
///   run inline and bypass the dispatch path, so the limit is silently
///   unenforced ([`HarvestBuilderError::RateLimitKeyExprOnLocalActivity`]);
/// - a dynamic `rate_limit(key = …)` without an `rps`
///   ([`HarvestBuilderError::RateLimitKeyExprWithoutCap`]);
/// - two activities sharing a normalized dynamic key-expression that declare
///   different `rps`/`burst` — the shared bucket's config would become
///   insertion-order dependent under `ON CONFLICT DO NOTHING`
///   ([`HarvestBuilderError::RateLimitKeyMismatch`]);
/// - a static `rate_limit_key` squatting the reserved `dyn-rate:` prefix
///   ([`HarvestBuilderError::RateLimitKeyReservedPrefix`]);
/// - a static `rate_limit_key`/`rate_limit_burst` without `rps`;
/// - two activities sharing a static key with different `rps`/`burst`.
///
/// Accepts an iterator of `&ActivityInfo`, not a slice. So it validates both
/// the builder's `Vec<ActivityInfo>` and the worker registry's
/// `HashMap<String, ActivityInfo>::values()` without an owned copy
/// (`ActivityInfo` is not `Clone`). Mismatch detection is order-independent:
/// any two disagreeing configs reject. So the registry's non-deterministic
/// iteration order cannot change whether a conflicting set is rejected. It
/// changes only the order of the error's contributor list.
///
/// # Errors
///
/// Returns the first [`HarvestBuilderError`] of the checks above.
pub fn validate_activity_rate_limits<'a>(
    activities: impl IntoIterator<Item = &'a crate::info::ActivityInfo>,
) -> Result<(), HarvestBuilderError> {
    use std::collections::HashMap;

    let mut seen: HashMap<&str, RateLimitKeyEntry> = HashMap::new();
    // Dynamic per-key rate-limit expressions (issue #699) live in a separate
    // map keyed on the dot-path EXPRESSION. So static keys and dynamic
    // (`dyn-rate:{expr}:{tenant}`) buckets are validated separately. The
    // enqueue path namespaces them, so they never collide.
    let mut seen_dynamic: HashMap<&str, RateLimitKeyEntry> = HashMap::new();

    for activity in activities {
        // Positivity (issue #699): reject a non-finite or non-positive rps or
        // burst, static OR dynamic, before either branch.
        check_rate_limit_positive(activity)?;

        // Dynamic per-key rate limit (issue #699): validated in its own map.
        // It never touches the static path below, because the macro
        // suppresses its static `rate_limit_key`.
        if let Some(key_expr) = activity.rate_limit_key_expr {
            // A dynamic per-key rate limit on a LOCAL activity is silently
            // unenforced. Local activities run inline through
            // `run_local_activity_inline`. They bypass the task-dispatch and
            // enqueue path where per-key rate limiting lives. The `#[activity]`
            // macro rejects this at parse time, but a hand-built `ActivityInfo`
            // (direct `HandlerRegistry`) bypasses the macro. Fail loud
            // (issue #699). Scope: this rejects the DYNAMIC form only. The
            // static-rate-on-local asymmetry (#332) is a documented follow-up.
            if activity.is_local {
                return Err(HarvestBuilderError::RateLimitKeyExprOnLocalActivity {
                    activity: activity.name.to_string(),
                    key: key_expr.to_string(),
                });
            }
            let Some(rps) = activity.rate_limit_rps else {
                return Err(HarvestBuilderError::RateLimitKeyExprWithoutCap {
                    activity: activity.name.to_string(),
                    key: key_expr.to_string(),
                });
            };
            // Normalize the `input.` prefix (issue #699).
            // `key = "input.tenant_id"` and `key = "tenant_id"` resolve the
            // same field and share one bucket, so they are validated together.
            let normalized_expr = key_expr.strip_prefix("input.").unwrap_or(key_expr);
            let effective_burst = activity.rate_limit_burst.unwrap_or(rps);
            let entry = seen_dynamic
                .entry(normalized_expr)
                .or_insert_with(|| RateLimitKeyEntry {
                    first_rps: rps,
                    first_burst: effective_burst,
                    contributors: Vec::new(),
                });
            entry
                .contributors
                .push((activity.name.to_string(), rps, activity.rate_limit_burst));
            if (entry.first_rps - rps).abs() > 1e-9
                || (entry.first_burst - effective_burst).abs() > 1e-9
            {
                let mapped = entry
                    .contributors
                    .iter()
                    .map(|(name, r, b)| (name.clone(), FloatEq(*r), b.map(FloatEq)))
                    .collect();
                return Err(HarvestBuilderError::RateLimitKeyMismatch {
                    key: key_expr.to_string(),
                    activities: mapped,
                });
            }
            continue;
        }

        // rate_limit_key without rate_limit_rps silently bypasses or breaks — reject it.
        if let (Some(key), None) = (activity.rate_limit_key, activity.rate_limit_rps) {
            return Err(HarvestBuilderError::RateLimitKeyWithoutCap {
                activity: activity.name.to_string(),
                key: key.to_string(),
            });
        }

        if activity.rate_limit_burst.is_some() && activity.rate_limit_rps.is_none() {
            return Err(HarvestBuilderError::InvalidWorkerConfig(format!(
                "activity '{}' declares rate_limit_burst but no rate_limit_rps",
                activity.name
            )));
        }

        let Some(rps) = activity.rate_limit_rps else {
            continue;
        };

        let effective_burst = activity.rate_limit_burst.unwrap_or(rps);
        let effective_key: &str = activity.rate_limit_key.unwrap_or(activity.name);

        // A static bucket key must not squat either caller-keyed namespace:
        // `dyn-rate:` (per-key/dynamic buckets, issue #699) or
        // `start-throttle:` (workflow-start throttles, issue #607). Static and
        // generated keys both register `ON CONFLICT DO NOTHING` in the shared
        // `harvest_rate_limit_buckets` table. So a static key that collides
        // with a generated string races first-writer-wins on the bucket's
        // rate/burst.
        //
        // Checked on the EFFECTIVE key, not on `rate_limit_key` alone (issue
        // #1127). The static bucket a worker registers falls back to the
        // activity NAME when no key is given. A hand-built `ActivityInfo` named
        // `start-throttle:reports` would otherwise pass validation and
        // register a squatting bucket. (The `#[activity]` macro
        // cannot produce such a name — a Rust identifier holds neither `-` nor
        // `:` — so this reaches only a directly-constructed `ActivityInfo`.)
        //
        // Scoped to activities that declare a limit, because only they
        // register a bucket. An activity merely NAMED like one, with no rate
        // limit, registers nothing and is left alone.
        //
        // `start-throttle:` was a follow-up when #699 reserved `dyn-rate:`,
        // because a squat was then only a namespace nit. Issue #1127 made it a
        // stranding bug. The idle-bucket GC collects exactly these two
        // namespaces. It relies on everything in them to re-register in the
        // same transaction as the work that needs it. That is true for a
        // generated key. It is false for a static key, which re-registers only
        // at worker startup.
        //
        // The literals also mirror the macro's own compile-time reject in
        // `autumn-harvest-macros`.
        if let Some(prefix) = RESERVED_RATE_LIMIT_KEY_PREFIXES
            .into_iter()
            .find(|prefix| effective_key.starts_with(prefix))
        {
            return Err(HarvestBuilderError::RateLimitKeyReservedPrefix {
                activity: activity.name.to_string(),
                key: effective_key.to_string(),
                prefix,
            });
        }
        let entry = seen
            .entry(effective_key)
            .or_insert_with(|| RateLimitKeyEntry {
                first_rps: rps,
                first_burst: effective_burst,
                contributors: Vec::new(),
            });
        entry
            .contributors
            .push((activity.name.to_string(), rps, activity.rate_limit_burst));

        if (entry.first_rps - rps).abs() > 1e-9
            || (entry.first_burst - effective_burst).abs() > 1e-9
        {
            let mapped = entry
                .contributors
                .iter()
                .map(|(name, r, b)| (name.clone(), FloatEq(*r), b.map(FloatEq)))
                .collect();
            return Err(HarvestBuilderError::RateLimitKeyMismatch {
                key: effective_key.to_string(),
                activities: mapped,
            });
        }
    }

    Ok(())
}

/// Reject a name registered as BOTH a WASM activity binding and a native
/// `#[activity]` (issue #965).
///
/// `wasm_activity(...)` pushes a placeholder `ActivityInfo` ([`is_wasm_stub`])
/// and records a `WasmBinding`. A later native `.activities(...)` with the
/// same name wins in the handler registry, a last-registration-wins `HashMap`.
/// The WASM binding lingers, so the worker's WASM dispatch seam still resolves
/// it. It runs the sandboxed guest under the native metadata, a silent wrong
/// implementation. Fail closed instead.
///
/// [`is_wasm_stub`]: crate::info::ActivityInfo::is_wasm_stub
#[cfg(feature = "wasm-activities")]
pub(super) fn validate_wasm_activity_name_collisions(
    wasm_bindings: &std::collections::HashMap<String, crate::wasm_store::WasmBinding>,
    activities: &[crate::info::ActivityInfo],
) -> Result<(), HarvestBuilderError> {
    for activity in activities {
        // A native (non-placeholder) activity whose name is also a WASM binding
        // is the ambiguous case. The WASM-activity placeholder itself IS a WASM
        // binding by construction, so exclude it via `is_wasm_stub`.
        if !activity.is_wasm_stub() && wasm_bindings.contains_key(activity.name) {
            return Err(HarvestBuilderError::WasmActivityNameCollision {
                activity: activity.name.to_string(),
            });
        }
    }
    Ok(())
}

/// Build the WASM trust policy, check every registered module against it,
/// and install it on the shared store (issue #1838).
#[cfg(feature = "wasm-activities")]
pub(super) fn install_wasm_trust_policy(
    config: &crate::wasm_signing::WasmTrustConfig,
    registrations: &[(String, Vec<u8>, Option<String>)],
    store: Option<&crate::wasm_activities::WasmModuleStore>,
) -> Result<(), HarvestBuilderError> {
    use crate::wasm_signing::{WasmTrustPolicy, WasmTrustPolicyError};

    if config.is_unset() {
        return Ok(());
    }
    let policy = WasmTrustPolicy::from_config(config).map_err(|e| match e {
        WasmTrustPolicyError::InvalidEd25519Key(e) => {
            HarvestBuilderError::WasmTrustedKeyInvalid { index: e.index }
        }
        WasmTrustPolicyError::InvalidMlDsaKey { index } => {
            HarvestBuilderError::WasmTrustedMlDsaKeyInvalid { index }
        }
        WasmTrustPolicyError::RequirementUnmet { requirement } => {
            HarvestBuilderError::WasmSignatureRequirementUnmet { requirement }
        }
    })?;
    for (name, bytes, signature) in registrations {
        let hash = crate::wasm_activities::WasmModuleStore::compute_hash(bytes);
        policy
            .verify(name, &hash, signature.as_deref())
            .map_err(|e| HarvestBuilderError::WasmModuleSignatureRejected {
                activity: name.clone(),
                reason: e.to_string(),
            })?;
    }
    if let Some(store) = store {
        store.set_trust_policy(Some(policy));
    }
    Ok(())
}

/// Reject local activities whose `default_start_to_close` exceeds the worker
/// cap. Failing early gives operators a clear error instead of a runtime surprise.
pub(super) fn validate_local_activity_timeouts(
    activities: &[crate::info::ActivityInfo],
    cap: Duration,
) -> Result<(), HarvestBuilderError> {
    for activity in activities {
        if !activity.is_local {
            continue;
        }
        if let Some(actual) = activity.default_start_to_close.filter(|stc| *stc > cap) {
            return Err(HarvestBuilderError::LocalActivityStartToCloseExceedsCap {
                activity: activity.name.to_string(),
                actual,
                cap,
            });
        }
    }
    Ok(())
}
