//! Business-day anchors that a run freezes in its history.

use crate::error::{HarvestError, HarvestResult};
use jiff::Timestamp;

/// Reserved `side_effect` name prefix for business-day freezes (issue #806).
///
/// Follows the `__harvest_deadline_probe` convention (issue #772) so an author's
/// own `ctx.side_effect("business_day:x", ..)` can never collide with an
/// engine-recorded business-day resolution.
pub(super) const BUSINESS_DAY_SIDE_EFFECT_PREFIX: &str = "__harvest_business_day:";

/// The frozen outcome of a business-day resolution (issue #806).
///
/// Serialized into a single `SideEffectRecorded { kind: Custom, name:
/// "__harvest_business_day:{seq}:{id}" }` event. The `v` tag follows the
/// `harvest_activity_failure_v1` precedent so the payload schema can evolve
/// without breaking already-recorded histories.
///
/// **Every arm is a deterministic function of `(anchor, n, calendar snapshot)`**,
/// the rejections included. So replaying the recorded value reproduces the
/// caller's `Result` exactly, and never reads the calendar again.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub(super) struct FrozenBusinessDay {
    /// Payload schema version.
    v: u8,
    #[serde(flatten)]
    outcome: FrozenBusinessDayOutcome,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum FrozenBusinessDayOutcome {
    /// The resolution succeeded.
    Resolved {
        anchor: Timestamp,
        deadline: Timestamp,
        calendar: String,
        /// Non-business dates stepped over — the audit trail that answers
        /// "why did this land on Tuesday?" from history alone.
        skipped: Vec<jiff::civil::Date>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        coverage_end: Option<jiff::civil::Date>,
    },
    /// The named calendar is not in the registered snapshot.
    UnknownCalendar { anchor: Timestamp, calendar: String },
    /// The calendar could not cover the requested span.
    Rejected {
        anchor: Timestamp,
        calendar: String,
        rejection: crate::calendar::BusinessDayRejection,
    },
}

impl FrozenBusinessDay {
    pub(super) fn resolved(
        anchor: Timestamp,
        calendar: String,
        res: &crate::calendar::BusinessDayResolution,
        coverage_end: Option<jiff::civil::Date>,
    ) -> Self {
        Self {
            v: 1,
            outcome: FrozenBusinessDayOutcome::Resolved {
                anchor,
                deadline: res.deadline,
                calendar,
                skipped: res.skipped.clone(),
                coverage_end,
            },
        }
    }

    pub(super) const fn unknown_calendar(anchor: Timestamp, calendar: String) -> Self {
        Self {
            v: 1,
            outcome: FrozenBusinessDayOutcome::UnknownCalendar { anchor, calendar },
        }
    }

    pub(super) const fn rejected(
        anchor: Timestamp,
        calendar: String,
        rejection: crate::calendar::BusinessDayRejection,
    ) -> Self {
        Self {
            v: 1,
            outcome: FrozenBusinessDayOutcome::Rejected {
                anchor,
                calendar,
                rejection,
            },
        }
    }

    /// The anchor captured at resolution time, whichever arm was frozen.
    const fn anchor(&self) -> Timestamp {
        match &self.outcome {
            FrozenBusinessDayOutcome::Resolved { anchor, .. }
            | FrozenBusinessDayOutcome::UnknownCalendar { anchor, .. }
            | FrozenBusinessDayOutcome::Rejected { anchor, .. } => *anchor,
        }
    }

    /// Map the frozen record back to the caller's `Result`.
    ///
    /// A rejection maps to a typed `HarvestError`, **never** to a zero-duration
    /// "fire now". A "fire now" would silently escalate at once, not at the
    /// intended business deadline.
    pub(super) fn into_result(self) -> HarvestResult<ResolvedBusinessDay> {
        let anchor = self.anchor();
        match self.outcome {
            FrozenBusinessDayOutcome::Resolved { deadline, .. } => {
                Ok(ResolvedBusinessDay { anchor, deadline })
            }
            FrozenBusinessDayOutcome::UnknownCalendar { calendar, .. } => {
                Err(HarvestError::NotFound(format!(
                    "business calendar '{calendar}' is not in the registered BusinessCalendars \
                     snapshot; this resolution is frozen in history, so fixing the name requires \
                     a workflow reset"
                )))
            }
            FrozenBusinessDayOutcome::Rejected {
                calendar,
                rejection,
                ..
            } => Err(HarvestError::Config(format!(
                "business calendar '{calendar}': {rejection}; this resolution is frozen in \
                 history, so extending the calendar requires a workflow reset"
            ))),
        }
    }
}

/// A successfully frozen business-day resolution.
pub(super) struct ResolvedBusinessDay {
    /// The instant the resolution was anchored on.
    pub(crate) anchor: Timestamp,
    /// The resolved fire instant.
    pub(crate) deadline: Timestamp,
}
