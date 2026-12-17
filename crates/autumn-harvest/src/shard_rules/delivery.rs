//! The verdict of a by-id outbox delivery, once the fan-out view counts.

/// What to do with a shard-local by-id delivery outcome, once the cross-shard
/// resolution's view is taken into account.
///
/// A pure function for the same reason as
/// `worker::classify_cross_shard_continue_as_new` and `classify_successor_slot`.
/// The interesting cases form a matrix over two inputs. The window that
/// produces them is microseconds wide: the key moves shards between the
/// global resolution and the shard-local delivery read. That window has no
/// test seam. This classification makes the matrix exhaustively testable
/// without one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByIdVerdict {
    /// Record the outcome the shard-local read reported.
    Record,
    /// The two views disagree, or the target is momentarily unresolvable.
    /// Leave the row pending so a later sweep re-resolves globally.
    LeavePending,
    /// No run found anywhere: apply the caller's grace-window policy.
    NotFoundPolicy,
}

/// The by-id verdict for one shard-local outcome.
///
/// `resolved_terminal`/`resolved_absent` describe what the *shard-local* read
/// found; `expected_live` is whether the cross-shard resolution had just seen a
/// **live** run on this same shard.
///
/// The one non-obvious row is `expected_live && (terminal || absent)`. The two
/// reads disagree, and only one of them can see across shards. So the
/// shard-local verdict is not evidence that the key is dead. It is evidence
/// that the key moved. Recording it would durably fail a signal `not_running`,
/// or report a cancel as a no-op success, against a run alive on another
/// shard. Retrying terminates. Once the key really is terminal everywhere, the
/// global winner is terminal too. `expected_live` is then `false`, and the
/// verdict is recorded.
#[must_use]
pub const fn classify_by_id_outcome(
    expected_live: bool,
    resolved_terminal: bool,
    resolved_absent: bool,
) -> ByIdVerdict {
    if expected_live && (resolved_terminal || resolved_absent) {
        return ByIdVerdict::LeavePending;
    }
    if resolved_absent {
        return ByIdVerdict::NotFoundPolicy;
    }
    ByIdVerdict::Record
}

/// Whether a by-id fan-out's `other_live` observation should be counted as
/// topology-drift evidence.
///
/// Pulled out as a pure predicate, for the same reason as
/// `classify_by_id_outcome`. The interesting case needs a fan-out that is
/// both partial and ambiguous. That window has no test seam in the
/// resolver itself.
///
/// A partial fan-out that also saw `other_live` is not this signal. It is
/// the ordinary partial-view case `by_id_found_over_incomplete_fanout`
/// already counts. Only a fan-out that reached every expected shard and
/// still saw a second live run is evidence the precondition, not the
/// view, produced the ambiguity.
#[must_use]
pub const fn should_record_other_live_observed(
    other_live_is_empty: bool,
    uninspected_is_empty: bool,
) -> bool {
    !other_live_is_empty && uninspected_is_empty
}
