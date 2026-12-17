//! The process-global runtime configuration, and the signal of a disabled export.

use super::builder_config::AuditExportBuilderConfig;
#[cfg(feature = "db")]
use super::claim::claim_shard_chained;
use super::decisions::ExportBackoff;
#[cfg(feature = "db")]
use super::deliver::ClaimedBatch;
use super::sink::AuditSink;
use crate::completion_callback::CallbackSecret;
#[cfg(feature = "db")]
use jiff::Timestamp;

/// Bound on acquiring a shard's connection inside the scanner (issue #953).
///
/// `pool.get()` can be an **unbounded** wait, because a pool may have no
/// deadpool `Timeouts`. The scanner already holds a connection when it runs.
/// The timeout checker checks one out before it calls
/// `enforce_timeouts_once`. For a per-shard checker, that connection comes
/// from the same pool this function then asks for a second one. On a
/// one-connection pool that is a self-deadlock. The wait never returns, audit
/// export never runs, and every scanner resident sequenced after it is
/// wedged with it.
///
/// The bound converts the indefinite park into "skip this shard for one
/// tick". That is visible in the log and self-heals. It mirrors
/// `worker::shard_acquire_bound`, added for the same class of bug in #961.
/// It is generous on purpose: it stops an *indefinite* block, and does not
/// police normal contention on a busy pool.
pub const SHARD_ACQUIRE_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

/// Bound reserved for the acknowledgement query itself, on top of
/// [`SHARD_ACQUIRE_BOUND`] (PR #1520).
///
/// `SHARD_ACQUIRE_BOUND` alone only reserves time for the post-delivery
/// connection checkout. A checkout that uses nearly all of that bound
/// leaves `apply_outcome` no margin before `lease_until`. A second exporter
/// could then reclaim the shard first, and the acknowledgement would be
/// rejected even though the batch was genuinely delivered.
///
/// This reserves additional time for that query alone. Deliberately
/// generous for a single guarded `UPDATE`, matching `SHARD_ACQUIRE_BOUND`'s
/// own margin above normal-case latency.
pub const ACK_QUERY_BOUND: std::time::Duration = std::time::Duration::from_secs(2);

/// Splits a reserve between the post-delivery checkout and the
/// acknowledgement query. The split keeps their uncapped proportion
/// (PR #1520).
///
/// The caller never passes a `reserve` above `SHARD_ACQUIRE_BOUND` plus
/// `ACK_QUERY_BOUND`, only at or below it. So this only ever shrinks the
/// two bounds together, never widens either one. A short lease can cap
/// `reserve` well below their sum.
///
/// Using the fixed, uncapped bounds for each step regardless would let the
/// checkout alone consume a reserve meant to cover both steps. The
/// acknowledgement would then get no margin at all.
#[cfg(feature = "db")]
pub fn split_reserve(reserve: std::time::Duration) -> (std::time::Duration, std::time::Duration) {
    let total = SHARD_ACQUIRE_BOUND + ACK_QUERY_BOUND;
    let checkout_nanos = reserve.as_nanos() * SHARD_ACQUIRE_BOUND.as_nanos() / total.as_nanos();
    let checkout =
        std::time::Duration::from_nanos(u64::try_from(checkout_nanos).unwrap_or(u64::MAX));
    (checkout, reserve.saturating_sub(checkout))
}

/// Default lease held on a shard's cursor while a batch is in flight.
///
/// Long enough to cover a slow sink, short enough that a crashed exporter's
/// shard resumes promptly. A lease that expires early is safe: it costs a
/// duplicate delivery, which the receiver dedupes on `(shard, seq)`. A lease
/// that expires late costs export lag.
///
/// **It also bounds the sink call itself.** The exporter wraps every
/// `deliver` in a timeout of exactly the configured lease. So a sink can
/// never outlive its own claim. Without that, a sink slower than the lease
/// would livelock: each attempt is superseded by the next claim, and the
/// cursor never advances. It would also wedge the shared background scanner
/// behind an embedder-supplied `await`.
pub const DEFAULT_EXPORT_LEASE: std::time::Duration = std::time::Duration::from_secs(60);

/// Everything the exporter needs at runtime, installed once at startup.
///
/// `None` (the default, before any builder wiring runs) means the scanner is
/// fully inert. [`fire_due_audit_exports`](super::fire_due_audit_exports) returns `Ok(0)` before issuing a
/// query, so an embedder who never configures a sink sees zero query
/// behavior change and zero scanner work (AC8). The partial index is built
/// lazily on the first tick; see the module-level note above (issue #1667).
#[derive(Clone)]
pub struct AuditExportRuntimeConfig {
    /// Embedder-supplied (or plugin-default) transport.
    pub sink: std::sync::Arc<dyn AuditSink>,
    /// HMAC key for `X-Harvest-Signature`.
    pub secret: CallbackSecret,
    /// Records claimed and delivered per batch, clamped to
    /// `[1, MAX_EXPORT_BATCH_SIZE]` at read time.
    pub batch_size: i64,
    /// Capped exponential backoff after a sink failure.
    pub backoff: ExportBackoff,
    /// How long a claim holds a shard's cursor.
    pub lease: std::time::Duration,
    /// Key for the audit hash chain (issue #1838). `None` stamps no chain.
    pub chain_key: Option<crate::audit_chain::AuditChainKey>,
}

#[cfg(feature = "db")]
impl AuditExportRuntimeConfig {
    /// Claim a batch on `shard_id` with this config's batch size, lease and
    /// chain key. See [`claim_shard_chained`].
    ///
    /// # Errors
    /// Returns `HarvestError` on a database failure.
    pub async fn claim(
        &self,
        conn: &mut diesel_async::AsyncPgConnection,
        shard_id: i32,
        now: Timestamp,
    ) -> crate::error::HarvestResult<Option<ClaimedBatch>> {
        claim_shard_chained(
            conn,
            shard_id,
            self.batch_size,
            self.lease,
            now,
            self.chain_key.as_ref(),
        )
        .await
    }
}

// Write this static through [`set_global_audit_export_config`]. A direct write
// skips the disable tracking of issue #1506, and the gauges then keep their
// last value.
//
// `Arc`-wrapped for the same reason as `GLOBAL_CALLBACK_CONFIG` (issue #605).
// Every read clones the value out of the lock. Without the `Arc`, each scanner
// tick would deep-copy the owned fields of a value that changes only at
// startup.
pub static GLOBAL_AUDIT_EXPORT_CONFIG: std::sync::RwLock<
    Option<std::sync::Arc<AuditExportRuntimeConfig>>,
> = std::sync::RwLock::new(None);

/// Read [`GLOBAL_AUDIT_EXPORT_CONFIG`], tolerating a poisoned lock.
///
/// Mirrors `completion_callback::read_global_callback_config`. A poisoned
/// `RwLock` means another thread panicked while it held the write guard. The
/// write path performs a single `*lock = Some(..)`, which a panic cannot
/// leave half-applied. So the data behind the guard is still valid. A bare
/// `.read().ok()` would instead let one unrelated panic silently stop audit
/// export, a compliance gap, for the rest of the process's life.
///
/// Each exporter reads it at the top of each turn. The `SQLite` plugin
/// does so too, so a replaced or cleared config takes effect on both
/// backends.
#[must_use]
pub fn read_global_audit_export_config() -> Option<std::sync::Arc<AuditExportRuntimeConfig>> {
    match GLOBAL_AUDIT_EXPORT_CONFIG.read() {
        Ok(guard) => guard.clone(),
        Err(poisoned) => {
            tracing::error!(
                "GLOBAL_AUDIT_EXPORT_CONFIG lock was poisoned by a panic elsewhere in the \
                 process; recovering the last-written config rather than treating it as \
                 unconfigured (which would silently stop audit export)"
            );
            poisoned.into_inner().clone()
        }
    }
}

/// Install [`GLOBAL_AUDIT_EXPORT_CONFIG`] for an embedder using the core
/// `HarvestBuilder::build()` -> `into_worker_parts()` path directly.
///
/// Mirrors
/// [`crate::completion_callback::install_global_callback_config_for_direct_worker`]
/// and exists for the same reason (issue #921). The plugin's runner is the
/// only installer this crate ships. Without this, a direct core embedder would
/// get an `audit_export_*` builder API that silently did nothing. A
/// silently-inert audit export is a compliance gap found at audit time.
///
/// Only an **embedder-supplied [`AuditSink`]** can be installed here: core
/// ships no HTTP client, so a bare `audit_export_webhook(...)` has no
/// transport on this path. That case is logged rather than ignored, since the
/// embedder plainly intended export to happen.
///
/// **Clears any prior config when this runtime configures none**, for the
/// same reason as the callback installer. The config is a single process-wide
/// static. So a second runtime built without a sink must not keep shipping
/// audit records to the first runtime's destination.
///
/// That clear marks export as disabled (issue #1506). Each export tick then
/// reports its shards as unobserved until a sink is configured again.
pub fn install_global_audit_export_config_for_direct_worker(config: &AuditExportBuilderConfig) {
    if config.sink.is_none() && config.webhook_url.is_some() {
        tracing::warn!(
            "audit_export_webhook(...) was configured but this runtime was built \
             through the direct core worker path, which ships no HTTP client -- no \
             audit records will be exported. Supply audit_export_sink(...) with your \
             own AuditSink, or run through autumn-harvest-plugin, which provides the \
             default reqwest signed-webhook sink."
        );
    }
    set_global_audit_export_config(direct_worker_runtime_config(config).map(std::sync::Arc::new));
}

/// The runtime config the direct core worker path installs for `config`.
///
/// `None` without an embedder-supplied sink.
pub(super) fn direct_worker_runtime_config(
    config: &AuditExportBuilderConfig,
) -> Option<AuditExportRuntimeConfig> {
    let sink = config.sink.clone()?;
    let secret = config.secret.clone().unwrap_or_else(|| {
        tracing::warn!(
            "audit-export HMAC secret was never configured via \
             HarvestBuilder::audit_export_secret(...) -- every exported batch will be \
             signed with an empty key, which defeats the X-Harvest-Signature \
             tamper-evidence guarantee for any receiver relying on it"
        );
        CallbackSecret::new(Vec::new())
    });
    Some(AuditExportRuntimeConfig {
        sink,
        secret,
        batch_size: config.effective_batch_size(),
        backoff: config.backoff.clone(),
        lease: config.effective_lease(),
        chain_key: runtime_chain_key(config),
    })
}

/// The validated chain key for the runtime config (issue #1838).
///
/// It carries the accepted keys of `config` too. `try_build` already rejects
/// a short key, so this drops only a key that skipped the builder. It logs
/// that, because the chain or that accepted key is then off.
#[must_use]
pub fn runtime_chain_key(
    config: &AuditExportBuilderConfig,
) -> Option<crate::audit_chain::AuditChainKey> {
    let validate = |key: &CallbackSecret| {
        crate::audit_chain::AuditChainKey::new(key.as_bytes().to_vec())
            .inspect_err(|e| {
                tracing::error!(error = %e, "an audit chain key is too short and is ignored");
            })
            .ok()
    };
    let active = validate(config.chain_key.as_ref()?)?;
    Some(
        config
            .chain_accept_keys
            .iter()
            .filter_map(validate)
            .fold(active, crate::audit_chain::AuditChainKey::with_accepted_key),
    )
}

/// `true` after a live export config was removed and none replaced it.
///
/// Only [`set_global_audit_export_config`] writes it. A process that never
/// installed a sink never sets it, so it emits no new series (AC8).
static EXPORT_DISABLED_AFTER_ENABLE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Publish or clear [`GLOBAL_AUDIT_EXPORT_CONFIG`], and track the edge.
///
/// Replacing a `Some` with `None` marks export as disabled (issue #1506).
/// The exporter then reports each shard as unobserved. Without this, the
/// gauges keep their last value and the process looks healthy. Publishing a
/// `Some` clears the mark. The mark changes under the write lock. A tick reads
/// the mark without the lock, so it can lag one tick behind. The next tick
/// corrects it.
pub fn set_global_audit_export_config(config: Option<std::sync::Arc<AuditExportRuntimeConfig>>) {
    let mut lock = GLOBAL_AUDIT_EXPORT_CONFIG
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    apply_config_edge(&mut lock, &EXPORT_DISABLED_AFTER_ENABLE, config);
}

/// Store `config` in `slot` and update `disabled` for the edge.
///
/// Takes the flag as an argument so tests can use a private one.
pub(super) fn apply_config_edge(
    slot: &mut Option<std::sync::Arc<AuditExportRuntimeConfig>>,
    disabled: &std::sync::atomic::AtomicBool,
    config: Option<std::sync::Arc<AuditExportRuntimeConfig>>,
) {
    use std::sync::atomic::Ordering;

    let was_configured = slot.is_some();
    *slot = config;
    if slot.is_some() {
        disabled.store(false, Ordering::Relaxed);
    } else if was_configured {
        disabled.store(true, Ordering::Relaxed);
    }
}

#[cfg(feature = "db")]
pub(super) fn export_disabled_after_enable() -> bool {
    EXPORT_DISABLED_AFTER_ENABLE.load(std::sync::atomic::Ordering::Relaxed)
}

/// Shards an unconfigured tick reports on.
///
/// Mirrors the shard choice of [`fire_due_audit_exports`](super::fire_due_audit_exports): the assignments
/// when a sharded pool has any, else the pool default (or `0` when unsharded).
#[cfg(feature = "db")]
pub(super) fn disabled_tick_shards(
    pool_default: Option<i32>,
    assignments: &[crate::types::ShardId],
) -> Vec<i32> {
    if pool_default.is_some() && !assignments.is_empty() {
        assignments.iter().map(|s| s.as_i32()).collect()
    } else {
        vec![pool_default.unwrap_or(0)]
    }
}

/// Mark one shard unobserved when export was disabled (issue #1506).
///
/// Does nothing for a process that never had export configured.
#[cfg(feature = "db")]
pub(super) fn report_export_disabled(
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    shard: u16,
) {
    report_if_disabled(export_disabled_after_enable(), metrics, shard);
}

#[cfg(feature = "db")]
pub(super) fn report_if_disabled(
    disabled: bool,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    shard: u16,
) {
    if disabled {
        metrics.record_audit_export_observed(shard, false);
    }
}

/// `true` when an audit sink is configured in this process.
///
/// Two callers, and both matter:
/// - [`crate::audit::purge_old_audit_records`] uses it to decide whether the
///   "never purge an unexported record" guard is live. The cursor table
///   alone cannot decide the guard. An empty table means *either* "export
///   was never configured" (purge freely) *or* "export is configured but has
///   not ticked here yet" (purge nothing). And a stale cursor row left by a
///   since-disabled exporter would otherwise block retention forever.
/// - `GET /admin/audit-export` reports it as `sink_configured`, so an
///   operator can see export configured on the web app but not on the worker
///   fleet (or vice versa).
#[must_use]
pub fn is_configured() -> bool {
    read_global_audit_export_config().is_some()
}
