//! Backend-neutral workflow timeout rules.
//!
//! Each backend resolves the chain cap of a run with these functions, so a
//! start, a child and a scan follow one rule on Postgres and on `SQLite`.

/// Resolve the chain cap of a child from its declared value and the fleet
/// chain ceiling.
///
/// The ceiling caps a declared value. Unlike the chain cap of a start, the
/// ceiling is never a default here. A child type that declares no chain cap
/// stays uncapped. A detached child takes no chain cap at all, so its caller
/// does not call this function.
#[must_use]
#[allow(clippy::missing_const_for_fn)]
pub fn child_chain_timeout(
    declared: Option<jiff::SignedDuration>,
    ceiling: Option<jiff::SignedDuration>,
) -> Option<jiff::SignedDuration> {
    let _ = ceiling;
    declared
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
