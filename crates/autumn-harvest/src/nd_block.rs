//! Pure rules of the non-terminal replay-divergence block (issue #603).
//!
//! A replay divergence on a running run blocks the run. The run stays
//! `RUNNING`, its history gets no event, and its next cycle waits a backoff.
//! These rules read no storage, so every backend shares them. The Postgres
//! worker and the `SQLite` runtime both call them, so the two backends wait
//! the same backoff and stamp the same diagnostic.

use std::collections::HashMap;
use std::time::Duration;

use serde_json::Value;

use crate::error::NonDeterministicDetails;

/// Base delay before the first blocked re-dispatch (issue #603).
pub const BACKOFF_BASE_SECS: u64 = 5;

/// Ceiling on the blocked re-dispatch delay (issue #603).
///
/// Equal jitter puts the delay at the cap in `[150s, 300s]` (issue #1792). A
/// permanently diverging history thus re-dispatches at most once per 150s,
/// so a blocked cohort can never hot-loop worker slots. Retries are otherwise
/// unbounded. The block is rate-limited, not attempt-capped, so a rollback at
/// any later time still resumes the execution. These are the Temporal
/// workflow-task-retry semantics (see `docs/runbooks/nondeterminism-block.md`).
pub const BACKOFF_CAP_SECS: u64 = 300;

/// Capped exponential backoff for blocked re-dispatches: `5s * 2^count`,
/// capped at 300s (issue #603).
///
/// `block_count` is the `nd_block_count` of the execution *before* this block
/// is recorded. The first block thus has a 5s ceiling. The seventh and later
/// blocks have the full 300s cap. [`backoff_jittered`] picks the real delay
/// in `[ceiling/2, ceiling]`. This wraps the shared
/// [`crate::policy::compute_retry_delay`]. Its `attempt` is 1-based, so
/// `block_count` (0-based) maps to `block_count + 1`. Negative counts clamp to
/// attempt 1. The column cannot hold one, so that clamp is defensive.
#[must_use]
pub fn backoff(block_count: i32) -> Duration {
    crate::policy::compute_retry_delay(
        Duration::from_secs(BACKOFF_BASE_SECS),
        2.0,
        Duration::from_secs(BACKOFF_CAP_SECS),
        count_to_attempt(block_count),
    )
}

/// Map a 0-based count to the 1-based `attempt` of `compute_retry_delay`.
///
/// A negative count maps to attempt 1.
#[must_use]
pub fn count_to_attempt(count: i32) -> u32 {
    u32::try_from(count.max(0))
        .unwrap_or(u32::MAX)
        .saturating_add(1)
}

/// [`backoff`] with Equal jitter, in `[base/2, base]` (issue #1792).
///
/// When one bad deploy blocks many executions, they must not re-dispatch
/// together. The block loop has no attempt cap. Equal jitter keeps half the
/// backoff as a floor, so the loop cannot become a hot loop.
///
/// `stream_seed` selects the jitter. The Postgres worker derives it from the
/// ids of the workflow task, and the `SQLite` runtime from the execution id.
#[must_use]
pub fn backoff_jittered(block_count: i32, stream_seed: u64) -> Duration {
    crate::policy::equal_jitter(
        backoff(block_count),
        stream_seed,
        count_to_attempt(block_count),
    )
}

/// The jitter seed of the block of the run `exec_id`.
///
/// It is the seed of a workflow task of the run, which has no activity id.
#[must_use]
pub fn execution_stream_seed(exec_id: uuid::Uuid) -> u64 {
    crate::policy::retry_stream_seed_from_ids(Some(exec_id), None)
}

/// Builds the search-attrs diagnostic patch stamped on an execution when the
/// engine records a replay divergence (issues #480/#603).
///
/// The patch holds `failure_cause`, plus whichever of
/// `event_index`/`expected`/`actual`/`workflow_type`/`build_id` the
/// [`NonDeterministicDetails`] carries. The terminal failure path and the
/// non-terminal block path of each backend share it.
#[must_use]
pub fn search_attrs_patch(details: &NonDeterministicDetails) -> HashMap<String, Option<Value>> {
    let mut patch = HashMap::new();
    patch.insert(
        "failure_cause".to_string(),
        Some(serde_json::json!("non_determinism")),
    );
    if let Some(idx) = details.event_index {
        patch.insert("event_index".to_string(), Some(serde_json::json!(idx)));
    }
    if let Some(ref exp) = details.expected {
        patch.insert("expected".to_string(), Some(serde_json::json!(exp)));
    }
    if let Some(ref act) = details.actual {
        patch.insert("actual".to_string(), Some(serde_json::json!(act)));
    }
    if let Some(ref wf_type) = details.workflow_type {
        patch.insert(
            "workflow_type".to_string(),
            Some(serde_json::json!(wf_type)),
        );
    }
    if let Some(ref bid) = details.build_id {
        patch.insert("build_id".to_string(), Some(serde_json::json!(bid)));
    }
    patch
}

/// The inverse of [`search_attrs_patch`]: every key that patch can stamp,
/// mapped to `None` so a search-attrs merge deletes it.
///
/// Three cases apply it. A previously ND-blocked execution replays cleanly
/// (rollback recovery). A terminal transition closes out a previously-blocked
/// execution (a second reset). A reset-from-history fork is created from a
/// currently-blocked source. So no stale divergence diagnostic survives on a
/// healthy, terminal, or forked run.
#[must_use]
pub fn search_attrs_clear_patch() -> HashMap<String, Option<Value>> {
    crate::rerun_plan::DIVERGENCE_SEARCH_ATTRS
        .into_iter()
        .map(|k| (k.to_string(), None))
        .collect()
}
