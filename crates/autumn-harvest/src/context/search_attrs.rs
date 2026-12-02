//! Validation of search attribute keys and values.

use crate::error::{HarvestError, HarvestResult};
use serde_json::Value;
#[cfg(any(test, feature = "testing"))]
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Search-attribute validation helpers
// ---------------------------------------------------------------------------

const SEARCH_ATTR_KEY_MAX_LEN: usize = 64;

const RESERVED_SEARCH_ATTR_KEYS: &[&str] = &[
    "exec_id",
    "workflow_name",
    "shard_id",
    "status",
    "run_id",
    // The six replay-non-determinism diagnostic keys (issue #603). They are
    // reserved, so a business attribute of the workflow author never collides
    // with them. Otherwise the recovery clear of `nd_search_attrs_clear_patch`
    // would silently delete it.
    "failure_cause",
    "event_index",
    "expected",
    "actual",
    "workflow_type",
    "build_id",
];

const RESERVED_SEARCH_ATTR_PREFIX: &str = "_harvest";

/// Copy the test harness clock for an update handler context (issue #1991).
///
/// The handler gets its own counter, so a timer in the handler cannot move
/// the clock of the workflow body.
#[cfg(any(test, feature = "testing"))]
pub(super) fn snapshot_timer_clock(
    elapsed: &Arc<std::sync::atomic::AtomicU64>,
) -> Arc<std::sync::atomic::AtomicU64> {
    Arc::new(std::sync::atomic::AtomicU64::new(
        elapsed.load(std::sync::atomic::Ordering::Relaxed),
    ))
}

pub(super) fn validate_search_attr_key(key: &str) -> HarvestResult<()> {
    if key.is_empty() {
        return Err(HarvestError::InvalidSearchAttribute {
            reason: "search attribute key must not be empty".into(),
        });
    }
    if key.len() > SEARCH_ATTR_KEY_MAX_LEN {
        return Err(HarvestError::InvalidSearchAttribute {
            reason: format!(
                "search attribute key '{key}' exceeds maximum length of {SEARCH_ATTR_KEY_MAX_LEN}"
            ),
        });
    }
    if !key
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(HarvestError::InvalidSearchAttribute {
            reason: format!(
                "search attribute key '{key}' contains invalid characters; \
                 only [a-zA-Z0-9_-] are allowed"
            ),
        });
    }
    if RESERVED_SEARCH_ATTR_KEYS.contains(&key) {
        return Err(HarvestError::InvalidSearchAttribute {
            reason: format!("search attribute key '{key}' is reserved by the engine"),
        });
    }
    if key.starts_with(RESERVED_SEARCH_ATTR_PREFIX) {
        return Err(HarvestError::InvalidSearchAttribute {
            reason: format!("search attribute key '{key}' uses the reserved '_harvest' prefix"),
        });
    }
    Ok(())
}

pub(super) fn validate_search_attr_value(value: &Value) -> HarvestResult<()> {
    match value {
        Value::Object(_) => Err(HarvestError::InvalidSearchAttribute {
            reason:
                "search attribute values must be primitives (string, number, boolean, or null); \
                     objects are not allowed"
                    .into(),
        }),
        Value::Array(_) => Err(HarvestError::InvalidSearchAttribute {
            reason:
                "search attribute values must be primitives (string, number, boolean, or null); \
                     arrays are not allowed"
                    .into(),
        }),
        _ => Ok(()),
    }
}
