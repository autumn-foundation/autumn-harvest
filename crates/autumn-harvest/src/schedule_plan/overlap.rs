//! Overlap policies and the buffered-run list of a schedule.
//!
//! Nothing here needs a database, so the `SQLite` backend applies the same
//! policies as the Postgres scheduler.

use jiff::Timestamp;

use crate::policy::OverlapPolicy;

/// The action the scheduler takes when a new firing cannot start immediately
/// because `max_active_runs` is already reached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OverlapAction {
    /// Store this fire time in the schedule's buffer for later dispatch.
    Buffer { fire_time: Timestamp },
    /// Drop this firing, recording a skip metric with the given reason string.
    Drop { reason: &'static str },
    /// Cancel all in-flight runs for this workflow, then start the new firing.
    CancelAndProceed,
    /// Terminate all in-flight runs for this workflow, then start the new firing.
    TerminateAndProceed,
    /// Start the new firing and keep the in-flight runs (`AllowAll`).
    Proceed,
}

/// Most runs that one dispatch phase starts for an
/// [`OverlapPolicy::AllowAll`] schedule (issue #1985).
///
/// `AllowAll` ignores `max_active_runs`. After an outage, an unbounded
/// catch-up can list one slot per missed interval. This limit defers the
/// rest to the next tick, as the `max_active_runs` gate does.
///
/// A tick has two dispatch phases: the buffered drain and the fire. Each
/// phase takes its own fire claim, and each applies this limit. The limit
/// keeps each phase well inside its claim lease.
pub const ALLOW_ALL_MAX_STARTS_PER_TICK: u32 = 100;

/// Decide what to do with a new firing that cannot run immediately.
///
/// `buffered` is the current set of already-buffered fire times.
/// `buffer_all_max` is the cap for [`OverlapPolicy::BufferAll`].
#[allow(clippy::missing_const_for_fn)]
#[must_use]
pub fn apply_overlap_policy(
    policy: OverlapPolicy,
    fire_time: Timestamp,
    buffered: &[Timestamp],
    buffer_all_max: usize,
) -> OverlapAction {
    match policy {
        OverlapPolicy::Skip => OverlapAction::Drop {
            reason: "max_active_runs_reached",
        },
        OverlapPolicy::BufferOne => {
            if buffered.is_empty() {
                OverlapAction::Buffer { fire_time }
            } else {
                OverlapAction::Drop {
                    reason: "buffered_slot_full",
                }
            }
        }
        OverlapPolicy::BufferAll => {
            if buffered.len() < buffer_all_max {
                OverlapAction::Buffer { fire_time }
            } else {
                OverlapAction::Drop {
                    reason: "buffer_full",
                }
            }
        }
        OverlapPolicy::CancelOther => OverlapAction::CancelAndProceed,
        OverlapPolicy::TerminateOther => OverlapAction::TerminateAndProceed,
        OverlapPolicy::AllowAll => OverlapAction::Proceed,
    }
}

/// Deserialize the `buffered_runs` JSONB column into a sorted list of fire times.
///
/// Malformed entries are silently skipped, so a partial JSON corruption cannot
/// permanently wedge a schedule.
#[must_use]
pub fn parse_buffered_runs(value: &serde_json::Value) -> Vec<Timestamp> {
    let Some(arr) = value.as_array() else {
        return vec![];
    };
    let mut times: Vec<Timestamp> = arr
        .iter()
        .filter_map(|v| v.as_str())
        .filter_map(|s| s.parse::<Timestamp>().ok())
        .collect();
    times.sort();
    times
}

/// Public re-export of `parse_buffered_runs` for the plugin API layer.
#[must_use]
pub fn parse_buffered_runs_pub(value: &serde_json::Value) -> Vec<Timestamp> {
    parse_buffered_runs(value)
}

/// Serialize a list of fire times back into the `buffered_runs` JSONB column.
#[must_use]
pub fn buffered_runs_to_json(runs: &[Timestamp]) -> serde_json::Value {
    serde_json::Value::Array(
        runs.iter()
            .map(|t| serde_json::Value::String(crate::time::rfc3339(*t)))
            .collect(),
    )
}
