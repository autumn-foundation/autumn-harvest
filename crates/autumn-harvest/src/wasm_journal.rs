//! Journaled, capability-gated host calls for WASM activities (issue #2014).
//!
//! The host call lives in the `autumn-harvest-wasm` crate (issue #3087), in
//! its `host_call` module. Read that module for the guest ABI, the grants
//! and the journal. This module maps the result onto an [`ActivityFailure`].

use std::time::Duration;

use serde_json::Value;
use tokio_util::sync::CancellationToken;
use wasmtime::Module;

use crate::failure::ActivityFailure;
use crate::wasm_activities::{WasmLimits, WasmModuleStore};

pub use autumn_harvest_wasm::{
    HOST_CALL_DENIED, HOST_CALL_FUNCTION, HOST_CALL_INVALID, HOST_CALL_LIMIT, HOST_CALL_MODULE,
    HostCall, HostCallEntry, HostCallError, HostCallGrants, HostCallHandler, HostCallJournal,
    HostCallOutcome, MAX_HOST_CALL_BYTES, MAX_HOST_CALL_NAME_BYTES, MAX_HOST_CALLS,
    MAX_JOURNAL_BYTES,
};

/// The result of one journaled run.
#[derive(Debug)]
#[must_use = "persist the journal, also after a failure"]
pub struct JournaledRun {
    /// The guest output or the typed failure.
    pub result: Result<Value, ActivityFailure>,
    /// The earlier entries plus each new live entry. Persist it also after a
    /// failure, so the next attempt resumes from it.
    pub journal: HostCallJournal,
    /// Calls served from the earlier journal.
    pub replayed: usize,
    /// Calls that ran a handler or were denied live.
    pub live: usize,
}

impl From<autumn_harvest_wasm::JournaledRun> for JournaledRun {
    fn from(run: autumn_harvest_wasm::JournaledRun) -> Self {
        Self {
            result: run.result.map_err(ActivityFailure::from),
            journal: run.journal,
            replayed: run.replayed,
            live: run.live,
        }
    }
}

/// Run a WASM activity with journaled host calls.
///
/// See [`autumn_harvest_wasm::invoke_journaled`]. The returned journal holds
/// `prior` plus each new live entry. A divergence leaves it equal to `prior`.
#[allow(clippy::too_many_arguments)]
pub fn invoke_journaled(
    store: &WasmModuleStore,
    module: &Module,
    input: &Value,
    grants: &HostCallGrants,
    limits: &WasmLimits,
    deadline: Option<Duration>,
    prior: HostCallJournal,
    cancel: Option<&CancellationToken>,
) -> JournaledRun {
    autumn_harvest_wasm::invoke_journaled(
        store.sandbox(),
        module,
        input,
        grants,
        limits,
        deadline,
        prior,
        cancel,
    )
    .into()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::failure::ERROR_TYPE_WASM_JOURNAL_DIVERGENCE;

    const GUEST: &str = r#"
        (module
          (memory (export "memory") 1)
          (func (export "alloc") (param i32) (result i32) (i32.const 1024))
          (func (export "run") (param i32 i32) (result i64)
            (i64.or (i64.shl (i64.extend_i32_u (local.get 0)) (i64.const 32))
                    (i64.extend_i32_u (local.get 1)))))
    "#;

    #[test]
    fn a_malformed_journal_maps_to_an_activity_divergence() {
        let store = WasmModuleStore::new();
        let bytes = wat::parse_str(GUEST).unwrap();
        let module = store
            .get_or_compile(&WasmModuleStore::compute_hash(&bytes), &bytes)
            .unwrap();
        let entry = HostCallEntry {
            seq: 7,
            name: "clock".into(),
            request: "{}".into(),
            outcome: HostCallOutcome::Denied,
        };
        let prior = HostCallJournal {
            entries: vec![entry],
        };
        let run = invoke_journaled(
            &store,
            &module,
            &serde_json::json!({}),
            &HostCallGrants::new(),
            &WasmLimits::default(),
            None,
            prior.clone(),
            None,
        );
        let err = run.result.unwrap_err();
        assert_eq!(err.error_type, ERROR_TYPE_WASM_JOURNAL_DIVERGENCE);
        assert!(err.non_retryable);
        assert_eq!(run.journal, prior);
    }

    #[test]
    fn a_clean_run_with_no_grant_returns_the_output() {
        let store = WasmModuleStore::new();
        let bytes = wat::parse_str(GUEST).unwrap();
        let module = store
            .get_or_compile(&WasmModuleStore::compute_hash(&bytes), &bytes)
            .unwrap();
        let input = serde_json::json!({"a": 1});
        let run = invoke_journaled(
            &store,
            &module,
            &input,
            &HostCallGrants::new(),
            &WasmLimits::default(),
            None,
            HostCallJournal::default(),
            None,
        );
        assert_eq!(run.result.unwrap(), input);
        assert_eq!((run.replayed, run.live), (0, 0));
    }
}
