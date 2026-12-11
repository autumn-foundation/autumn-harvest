//! The `on_shutdown` hook: stop the Harvest runtime.

use std::sync::{Arc, Mutex, PoisonError};

use crate::api::HarvestApiState;

use super::HarvestRuntimeSlot;
#[cfg(feature = "connectors")]
use super::connectors::stop_connectors;

pub(super) async fn stop_harvest_runtime(
    slot: Arc<Mutex<HarvestRuntimeSlot>>,
    api_state: HarvestApiState,
) {
    // Issue #1812: autumn-web has already closed the listener at this point.
    // The linked probe state reported the drain earlier. This call covers a
    // state with no linked probes.
    api_state.begin_draining();
    let runtime = {
        slot.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .runtime
            .take()
    };

    let Some(runtime) = runtime else {
        // No runtime to stop (never started, or already stopped by a prior call).
        // No worker/scanner can be evaluating a completion trigger, so clearing the
        // global gate cache now is safe. The clear is ptr-eq guarded, so tearing
        // down this plugin never clobbers a concurrently-live sibling's cache. The
        // metrics recorder stays. Without a runtime, no recorder Arc exists to
        // ptr-eq against. This plugin never published one, or it is already cleared.
        crate::boot::clear_admission_globals(&api_state, None);
        api_state.clear();
        return;
    };

    // Capture the recorder Arc BEFORE `HarvestRunner::stop(self)` consumes the
    // runner. The global recorder clear after the stop ptr-eqs against it.
    let stopped_metrics = runtime
        .runner
        .api_runtime()
        .registry()
        .telemetry()
        .metrics
        .clone();

    // Issue #944: stop the broker consumers FIRST, before the runner. Each
    // `ConnectorRuntime::run` drains its in-flight dispatches before
    // returning, so a message whose dispatch already committed still gets
    // acknowledged rather than being redelivered after the restart.
    #[cfg(feature = "connectors")]
    stop_connectors(runtime.connectors).await;

    if let Some(gate_refresh) = runtime.gate_refresh {
        gate_refresh.stop().await;
    }
    if let Some(outbox) = runtime.outbox {
        outbox.shutdown.cancel();
        if let Err(error) = outbox.handle.await
            && !error.is_cancelled()
        {
            tracing::warn!(error = %error, "harvest outbox relay failed during shutdown");
        }
    }

    // Issue #618: stop the runner (all worker and timeout-scanner tasks) BEFORE
    // clearing the process-global admission gate cache and metrics recorder.
    // A worker or timeout scanner that evaluates a completion trigger reads
    // `global_admission_gate_cache()` in that window. If the globals cleared
    // while those tasks live, a trigger could start its target under an active
    // gate during shutdown or restart. That start would be unblocked and
    // uncounted. Once `stop()` returns, no task can evaluate a trigger, so the
    // clear is safe.
    runtime.runner.stop().await;

    // Issue #618: clear the process-global gate cache and metrics recorder.
    // The refresh loop of a stopped plugin is cancelled, so its cache goes
    // stale. It must never leak into a sibling plugin's completion-trigger gate
    // check. Each clear is ptr-eq guarded, so tearing down one plugin never
    // clobbers a concurrently-live sibling's cache or recorder. This mirrors
    // the #921 teardown of GLOBAL_CALLBACK_CONFIG.
    crate::boot::clear_admission_globals(&api_state, Some(&stopped_metrics));
    api_state.clear();
}
