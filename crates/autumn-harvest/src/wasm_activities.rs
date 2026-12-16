//! Sandboxed WebAssembly activities (issue #965).
//!
//! The sandbox itself is the `autumn-harvest-wasm` crate (issue #3087). It
//! holds the wasmtime engine, the deny-all linker, the fuel, memory and
//! wall-clock bounds, and the JSON-over-linear-memory guest ABI. Read its
//! crate docs for the sandbox model and the ABI.
//!
//! This module adapts that crate to the engine:
//!
//! - [`WasmModuleStore`] adds the publisher trust policy of
//!   [`crate::wasm_signing`] to the shared engine and module cache.
//! - Each invoke function maps a [`WasmFailure`] onto an [`ActivityFailure`]
//!   with the same error-type name and the same retry class.
//! - A module load error becomes a [`HarvestError::Config`].
//!
//! The `wasm-activities` Cargo feature gates everything here. A default build
//! pulls in neither `wasmtime` nor `wat`.

use std::ops::Deref;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use autumn_harvest_wasm::{WasmEngine, WasmFailure};
use tokio_util::sync::CancellationToken;
use wasmtime::Module;

use crate::error::HarvestError;
use crate::failure::ActivityFailure;

pub use autumn_harvest_wasm::{
    DEFAULT_FUEL, DEFAULT_MAX_WALL_CLOCK, DEFAULT_MEMORY_BYTES, EPOCH_TICK_INTERVAL,
    WASM_MAX_INSTANCES, WASM_MAX_MEMORIES, WASM_MAX_OUTPUT_BYTES, WASM_MAX_STACK_BYTES,
    WASM_MAX_TABLE_ELEMENTS, WASM_MAX_TABLES, WASM_MODULE_CACHE_CAP, WasmCapabilities, WasmLimits,
    deadline_ticks,
};

impl From<WasmFailure> for ActivityFailure {
    fn from(failure: WasmFailure) -> Self {
        if failure.kind.retryable() {
            Self::retryable(failure.error_type(), failure.message)
        } else {
            Self::non_retryable(failure.error_type(), failure.message)
        }
    }
}

/// The shared wasmtime engine and compiled-module cache of a worker, plus
/// its publisher trust policy.
///
/// Create one per worker process and share it across invocations. It
/// dereferences to [`WasmEngine`], so `engine`, `cached` and `cache_len`
/// work as before.
pub struct WasmModuleStore {
    engine: WasmEngine,
    trust: RwLock<Option<Arc<crate::wasm_signing::WasmTrustPolicy>>>,
}

impl WasmModuleStore {
    /// Construct a store with the default cache capacity
    /// ([`WASM_MODULE_CACHE_CAP`]).
    ///
    /// # Panics
    ///
    /// Panics under the fixed-config and thread-spawn faults of
    /// [`WasmEngine::new`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_cache_capacity(WASM_MODULE_CACHE_CAP)
    }

    /// Construct a store with an explicit compiled-module cache capacity.
    /// A `cap` of 0 is floored to 1.
    ///
    /// # Panics
    ///
    /// Panics under the same faults as [`WasmModuleStore::new`].
    #[must_use]
    pub fn with_cache_capacity(cap: usize) -> Self {
        Self {
            engine: WasmEngine::with_cache_capacity(cap),
            trust: RwLock::new(None),
        }
    }

    /// The sandbox engine.
    #[must_use]
    pub const fn sandbox(&self) -> &WasmEngine {
        &self.engine
    }

    /// Install the publisher trust policy (issue #1838).
    ///
    /// With a policy, dispatch runs a module only if a trusted key signed it.
    /// `None` removes the check. See [`crate::wasm_signing`].
    pub fn set_trust_policy(&self, policy: Option<crate::wasm_signing::WasmTrustPolicy>) {
        *self.trust.write().unwrap_or_else(PoisonError::into_inner) = policy.map(Arc::new);
    }

    /// The installed publisher trust policy, if any.
    #[must_use]
    pub fn trust_policy(&self) -> Option<Arc<crate::wasm_signing::WasmTrustPolicy>> {
        self.trust
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Compute the lowercase-hex SHA-256 content hash of module bytes.
    #[must_use]
    pub fn compute_hash(bytes: &[u8]) -> String {
        WasmEngine::compute_hash(bytes)
    }

    /// Resolve `hash` to a compiled [`Module`], compiling and caching on first
    /// use. The claimed `hash` is checked against `bytes` before compilation.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] if the bytes do not match the claimed
    /// hash, or if wasmtime fails to compile them.
    pub fn get_or_compile(&self, hash: &str, bytes: &[u8]) -> Result<Arc<Module>, HarvestError> {
        self.engine
            .get_or_compile(hash, bytes)
            .map_err(|e| HarvestError::Config(e.to_string()))
    }
}

impl Deref for WasmModuleStore {
    type Target = WasmEngine;

    fn deref(&self) -> &WasmEngine {
        &self.engine
    }
}

impl Default for WasmModuleStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Invoke a compiled WASM activity module against a JSON input.
///
/// See [`autumn_harvest_wasm::invoke_wasm`] for the bounds and the failure
/// classes. Each [`WasmFailure`] maps onto the [`ActivityFailure`] of the
/// same name.
///
/// # Errors
///
/// Returns an [`ActivityFailure`] classifying any sandbox denial, resource
/// exhaustion, guest trap, ABI violation, or contained host-glue panic.
pub fn invoke_wasm_activity(
    store: &WasmModuleStore,
    module: &Module,
    input: &serde_json::Value,
    caps: &WasmCapabilities,
    limits: &WasmLimits,
    deadline: Option<Duration>,
) -> Result<serde_json::Value, ActivityFailure> {
    autumn_harvest_wasm::invoke_wasm(&store.engine, module, input, caps, limits, deadline)
        .map_err(ActivityFailure::from)
}

/// Cancellable form of [`invoke_wasm_activity`].
///
/// See [`autumn_harvest_wasm::invoke_wasm_cancellable`] for the
/// cancellation and the pre-guest budget accounting.
///
/// # Errors
///
/// Returns an [`ActivityFailure`] classifying any sandbox denial, resource
/// exhaustion, guest trap, ABI violation, cooperative cancellation, or
/// contained host-glue panic.
#[allow(clippy::too_many_arguments)]
pub fn invoke_wasm_activity_cancellable(
    store: &WasmModuleStore,
    module: &Module,
    input: &serde_json::Value,
    caps: &WasmCapabilities,
    limits: &WasmLimits,
    deadline: Option<Duration>,
    dispatch_start: Option<Instant>,
    cancel: Option<&CancellationToken>,
) -> Result<serde_json::Value, ActivityFailure> {
    autumn_harvest_wasm::invoke_wasm_cancellable(
        &store.engine,
        module,
        input,
        caps,
        limits,
        deadline,
        dispatch_start,
        cancel,
    )
    .map_err(ActivityFailure::from)
}

/// Invoke a guest with pre-serialized input bytes. Returns the output and
/// the fuel that the guest consumed.
///
/// See [`autumn_harvest_wasm::invoke_wasm_guest_bytes`].
///
/// # Errors
///
/// Returns an [`ActivityFailure`] for the same causes as
/// [`invoke_wasm_activity_cancellable`].
#[cfg(feature = "hot-code-swap")]
pub(crate) fn invoke_wasm_guest_bytes(
    store: &WasmModuleStore,
    module: &Module,
    input_bytes: &[u8],
    caps: &WasmCapabilities,
    limits: &WasmLimits,
    deadline: Option<Duration>,
) -> Result<(serde_json::Value, u64), ActivityFailure> {
    autumn_harvest_wasm::invoke_wasm_guest_bytes(
        &store.engine,
        module,
        input_bytes,
        caps,
        limits,
        deadline,
    )
    .map_err(ActivityFailure::from)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::failure::{
        ERROR_TYPE_HOST_CALL_FAILED, ERROR_TYPE_RESOURCE_EXHAUSTED, ERROR_TYPE_SANDBOX_DENIED,
        ERROR_TYPE_WASM_JOURNAL_DIVERGENCE, ERROR_TYPE_WASM_OUTPUT_TOO_LARGE, ERROR_TYPE_WASM_TRAP,
    };
    use autumn_harvest_wasm::WasmFailureKind;

    const ECHO_WAT: &str = r#"
        (module
          (memory (export "memory") 1)
          (global $bump (mut i32) (i32.const 1024))
          (func (export "alloc") (param $len i32) (result i32)
            (local $ptr i32)
            (local.set $ptr (global.get $bump))
            (global.set $bump (i32.add (global.get $bump) (local.get $len)))
            (local.get $ptr))
          (func (export "run") (param $in_ptr i32) (param $in_len i32) (result i64)
            (i64.or
              (i64.shl (i64.extend_i32_u (local.get $in_ptr)) (i64.const 32))
              (i64.extend_i32_u (local.get $in_len)))))
    "#;

    #[test]
    fn each_sandbox_failure_keeps_its_engine_name_and_class() {
        let cases = [
            (
                WasmFailureKind::SandboxDenied,
                ERROR_TYPE_SANDBOX_DENIED,
                true,
            ),
            (
                WasmFailureKind::ResourceExhausted,
                ERROR_TYPE_RESOURCE_EXHAUSTED,
                false,
            ),
            (WasmFailureKind::WasmTrap, ERROR_TYPE_WASM_TRAP, false),
            (
                WasmFailureKind::WasmOutputTooLarge,
                ERROR_TYPE_WASM_OUTPUT_TOO_LARGE,
                true,
            ),
            (
                WasmFailureKind::WasmJournalDivergence,
                ERROR_TYPE_WASM_JOURNAL_DIVERGENCE,
                true,
            ),
            (
                WasmFailureKind::HostCallFailed,
                ERROR_TYPE_HOST_CALL_FAILED,
                false,
            ),
        ];
        for (kind, name, non_retryable) in cases {
            let failure = ActivityFailure::from(WasmFailure::new(kind, "detail"));
            assert_eq!(failure.error_type, name);
            assert_eq!(failure.non_retryable, non_retryable, "{name}");
            assert_eq!(failure.message, "detail");
        }
    }

    #[test]
    fn a_module_load_error_is_a_config_error() {
        let store = WasmModuleStore::new();
        let bytes = wat::parse_str(ECHO_WAT).unwrap();
        let err = store.get_or_compile("deadbeef", &bytes).unwrap_err();
        assert!(matches!(err, HarvestError::Config(ref m) if m.contains("integrity")));
        let err = store
            .get_or_compile(&WasmModuleStore::compute_hash(b"junk"), b"junk")
            .unwrap_err();
        assert!(matches!(err, HarvestError::Config(ref m) if m.contains("compile")));
    }

    #[test]
    fn the_adapter_runs_a_guest_and_maps_a_denial() {
        let store = WasmModuleStore::new();
        let bytes = wat::parse_str(ECHO_WAT).unwrap();
        let module = store
            .get_or_compile(&WasmModuleStore::compute_hash(&bytes), &bytes)
            .unwrap();
        assert_eq!(store.cache_len(), 1);
        let input = serde_json::json!({"n": 1});
        let out = invoke_wasm_activity(
            &store,
            &module,
            &input,
            &WasmCapabilities::default(),
            &WasmLimits::default(),
            None,
        )
        .unwrap();
        assert_eq!(out, input);

        let denied = wat::parse_str(
            r#"(module
                 (import "env" "fs_read" (func (param i32) (result i32)))
                 (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 0))
                 (func (export "run") (param i32 i32) (result i64) (i64.const 0)))"#,
        )
        .unwrap();
        let module = store
            .get_or_compile(&WasmModuleStore::compute_hash(&denied), &denied)
            .unwrap();
        let err = invoke_wasm_activity_cancellable(
            &store,
            &module,
            &input,
            &WasmCapabilities::default(),
            &WasmLimits::default(),
            None,
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(err.error_type, ERROR_TYPE_SANDBOX_DENIED);
        assert!(err.non_retryable);
    }

    #[test]
    fn the_trust_policy_is_unset_by_default() {
        let store = WasmModuleStore::default();
        assert!(store.trust_policy().is_none());
        store.set_trust_policy(None);
        assert!(store.trust_policy().is_none());
    }
}
