//! Backend-neutral workflow timeout rules.
//!
//! Each backend resolves the chain cap of a run with these functions. So a
//! start, a child and a scan follow one rule on Postgres and on `SQLite`.

/// Which timeout deadline fired for a scanned, expired workflow execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutKind {
    /// The per-run `execution_timeout` deadline (`deadline_at`) fired.
    Run,
    /// The chain-scoped lifetime cap deadline (`chain_deadline_at`) fired.
    Chain,
}

/// Resolve the effective chain-scoped lifetime cap from the workflow-declared
/// value and the fleet-wide builder ceiling.
///
/// The effective cap is the MINIMUM of any present values, and `None` only when
/// BOTH are absent. This DIVERGES on purpose from the per-run ceiling.
/// There the ceiling only caps a *specified* value (`(None, Some) => None`).
/// Here the ceiling ALSO acts as a fleet-wide DEFAULT
/// (`(None, Some) => Some(ceiling)`), so an operator can cap every chain even
/// when a workflow under-specifies.
#[must_use]
pub fn effective_chain_timeout(
    workflow: Option<jiff::SignedDuration>,
    ceiling: Option<jiff::SignedDuration>,
) -> Option<jiff::SignedDuration> {
    match (workflow, ceiling) {
        (Some(w), Some(c)) => Some(w.min(c)),
        (Some(w), None) => Some(w),
        // Unlike the per-run ceiling, this ceiling doubles as a fleet-wide default.
        (None, Some(c)) => Some(c),
        (None, None) => None,
    }
}

/// Given the two candidate deadlines on an expired scanned row and the scan
/// instant, decide which deadline fired and return it.
///
/// The chain deadline takes PRECEDENCE: if both fired, the run has exceeded its
/// whole-chain lifetime and is terminated as a chain timeout. A chain-only expiry
/// (no per-run deadline configured) is handled without panicking — the scanner
/// selects rows on either disjunct, so `deadline_at` may be `None` here.
///
/// Returns `None` when no deadline fired before `now`.
#[must_use]
pub fn classify_workflow_timeout(
    deadline_at: Option<jiff::Timestamp>,
    chain_deadline_at: Option<jiff::Timestamp>,
    now: jiff::Timestamp,
) -> Option<(jiff::Timestamp, TimeoutKind)> {
    let fired = |deadline: Option<jiff::Timestamp>| deadline.filter(|d| *d < now);
    fired(chain_deadline_at)
        .map(|chain| (chain, TimeoutKind::Chain))
        .or_else(|| fired(deadline_at).map(|run| (run, TimeoutKind::Run)))
}

/// Resolve the chain cap of a child from its declared value and the fleet
/// chain ceiling.
///
/// The ceiling caps a declared value. Unlike the chain cap of a start, the
/// ceiling is never a default here. A child type that declares no chain cap
/// stays uncapped. A detached child takes no chain cap at all, so its caller
/// does not call this function.
#[must_use]
pub fn child_chain_timeout(
    declared: Option<jiff::SignedDuration>,
    ceiling: Option<jiff::SignedDuration>,
) -> Option<jiff::SignedDuration> {
    let declared = declared?;
    Some(ceiling.map_or(declared, |ceiling| declared.min(ceiling)))
}

#[cfg(test)]
mod tests {
    use super::child_chain_timeout;
    use jiff::SignedDuration;

    /// The fleet chain ceiling caps the declared chain cap of a child. It is
    /// never the default of a child type that declares no cap.
    #[test]
    fn child_chain_timeout_caps_but_never_defaults() {
        let declared = SignedDuration::from_hours(10);
        let ceiling = SignedDuration::from_hours(2);
        assert_eq!(
            child_chain_timeout(Some(declared), Some(ceiling)),
            Some(ceiling)
        );
        assert_eq!(
            child_chain_timeout(Some(ceiling), Some(declared)),
            Some(ceiling)
        );
        assert_eq!(child_chain_timeout(Some(declared), None), Some(declared));
        assert_eq!(child_chain_timeout(None, Some(ceiling)), None);
        assert_eq!(child_chain_timeout(None, None), None);
    }
}
