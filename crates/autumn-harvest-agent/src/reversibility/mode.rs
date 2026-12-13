//! The read of the reversibility mode of a run (issue #2997).
//!
//! Section 2.1 of `docs/design/DESIGN-2972.md` holds the five steps. A run
//! reads the mode once at run start, and a durable agent reads it once at
//! each op start:
//!
//! 1. a signal probe, as `notice_gate` asks before its patch;
//! 2. the [`REVERSIBILITY_PATCH`] patch;
//! 3. one side effect that records the effective mode, the lower rank of
//!    the opt-in and the harness ceiling;
//! 4. the recorded mode. A recorded `Unknown` fails the workflow task
//!    through the contained-panic path (hub M7);
//! 5. the later patches, only when the mode is not `Off`. A root run asks
//!    the value patches of [`VALUE_PATCHES`] first. Their leading run gives
//!    the vocab. Each run then asks the phase patch [`UNKNOWN_PATCH`], and
//!    then the phase patch [`COMPENSATION_PATCH`].
//!
//! A task with no opt-in, or with an opt-in of `Off`, asks nothing. So its
//! history keeps the bytes of a run from before the patch. A run in flight
//! at the deploy meets no marker where the patch asks, so it stays `Off`.
//! A run that read its mode before phase 2 meets no phase 2 marker in the
//! same way. So it keeps the phase 1 behaviour to its end. A run that read
//! its mode before phase 3 keeps the phase 2 behaviour in the same way.

use autumn_harvest::context::WorkflowContext;

use super::RevMode;

/// The patch that gates the mode side effect, the gate, unit state and the
/// fan-out bound of phase 1 (hub section 2.2).
pub const REVERSIBILITY_PATCH: &str = "agent_reversibility";

/// A signal name that no client sends. A probe of it claims nothing.
///
/// The probe moves each signal that waits at the end of history into the
/// signal buffer. The patch then sees the real end of history, as the
/// approval notice probe explains.
pub const REVERSIBILITY_PROBE: &str = "agent.reversibility.probe";

/// The patch that gates the phase 2 commands of a run or an op (hub
/// section 2.2, issue #3021).
///
/// The commands are the reconcile activity, the pending gate, the outcome
/// mapping and the approval name of a tool call.
///
/// A run asks it after the mode, only when the mode is not `Off`. So an
/// opted-in run under a ceiling of `Off` records the mode marker only. A
/// fan-out child and a draw ask it too, because each one runs tool calls
/// under the mode of its parent.
pub const UNKNOWN_PATCH: &str = "agent_reversibility_unknown";

/// The patch that gates the phase 3 commands of a run or an op (hub
/// section 2.2, issue #3036).
///
/// The commands are `agent_tool_capture`, `agent_tool_effect`, the
/// registry and `tool_undo`. A run asks it right after [`UNKNOWN_PATCH`],
/// only when that patch passed. A run that read its mode under phase 1
/// then never asks it, because phase 3 builds on the phase 2 commands. A
/// fan-out child and a draw ask it too, as they ask [`UNKNOWN_PATCH`].
pub const COMPENSATION_PATCH: &str = "agent_reversibility_compensation";

/// The side effect that records the effective mode of a run or an op.
///
/// Replay reads the recorded mode and never recomputes it. So a worker with
/// another ceiling, or with a newer mode, replays the same branch.
pub const MODE_SIDE_EFFECT: &str = "agent.reversibility.mode";

/// The `agent_reversibility_value_<name>` patches, one for each enum value
/// after phase 0, in the order that the values were added (hub section 1.3).
///
/// Phase 1 adds no value, so the list is empty and the vocab is 1. A new
/// value appends its patch here, never in the middle.
pub const VALUE_PATCHES: [&str; 0] = [];

/// The vocab of a run that asks no value patch: every phase 0 value.
pub const BASE_VOCAB: u32 = 1;

/// The mode and the vocab that one run, or one durable op, recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevRun {
    /// The effective mode. It is never `Unknown`.
    pub mode: RevMode,
    /// The vocab index of the run. An activity clamps each class that it
    /// records to the values of this vocab.
    pub vocab: u32,
    /// Whether the run passed [`UNKNOWN_PATCH`]. Each phase 2 command of
    /// the run reads it. It is `false` when the mode is `Off`, and for a
    /// run that read its mode before phase 2.
    pub unknown_outcome: bool,
    /// Whether the run passed [`COMPENSATION_PATCH`]. It is `true` only
    /// when `unknown_outcome` is `true`. It is `false` for a run that read
    /// its mode before phase 3. A phase 3 command reads [`RevRun::acts`],
    /// never this field alone.
    pub compensation: bool,
}

impl RevRun {
    /// The read of a run with no opt-in, or of a run from before the patch.
    pub const OFF: Self = Self {
        mode: RevMode::Off,
        vocab: BASE_VOCAB,
        unknown_outcome: false,
        compensation: false,
    };

    /// Whether the run tracks reversibility at all.
    pub const fn is_on(self) -> bool {
        !matches!(self.mode, RevMode::Off)
    }

    /// Whether the phase 3 commands act in the run: the run passed
    /// [`COMPENSATION_PATCH`] and its mode is `Enforce` (issue #3052).
    ///
    /// `Shadow` changes no decision and touches no target. So under
    /// `Shadow` the run schedules no capture, sends no guarded write and
    /// mints no token. It keeps no registry, so it compensates nothing and
    /// reads no `tool_undo`.
    ///
    /// The lift of the class clamp also follows this rule. The lift holds
    /// only where a token holds the undo. A `Shadow` call takes the plain
    /// path and holds no token. A lifted bound would then disagree with its
    /// clamped live class, and the landing would count a violation that
    /// demotes the tool. A demotion stays in the state of a durable agent,
    /// so it would gate the tool in a later `Enforce` op. So a `Shadow` run
    /// reads its classes under the clamp, as it did under phase 2.
    pub const fn acts(self) -> bool {
        self.compensation && matches!(self.mode, RevMode::Enforce)
    }

    /// The mode that a task of the run carries: the mode when it is not
    /// `Off`, otherwise `None`. A child of a run with no opt-in then keeps
    /// the input bytes of a child from before the field.
    pub fn task_value(self) -> Option<RevMode> {
        self.is_on().then_some(self.mode)
    }
}

/// Why the harness refuses a reversibility ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CeilingRefused {
    /// `Unknown` is a mode of a newer release. A ceiling is never `Unknown`,
    /// so a live recording never holds it.
    Unknown,
}

impl std::fmt::Display for CeilingRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unknown => f.write_str("the reversibility ceiling cannot be unknown"),
        }
    }
}

impl std::error::Error for CeilingRefused {}

/// Check a ceiling that an app asks the harness for.
///
/// Phase 1 refused `Enforce`, because outcome kinds first exist in phase 2.
/// Issue #3031 closed the phase 2 gate, so the harness now allows it. A
/// class with a basis other than `HarnessVerified` stays clamped to
/// `Irreversible` until phase 3.
///
/// # Errors
///
/// Refuses `Unknown` always. It is a mode of a newer release.
pub const fn check_ceiling(mode: RevMode) -> Result<RevMode, CeilingRefused> {
    match mode {
        RevMode::Off | RevMode::Shadow | RevMode::Enforce => Ok(mode),
        RevMode::Unknown => Err(CeilingRefused::Unknown),
    }
}

/// The effective mode: the lower rank of the opt-in and the ceiling.
///
/// An unknown opt-in ranks highest, so it takes the ceiling. It never reads
/// as `Off` when the ceiling allows more.
#[must_use]
pub const fn effective(opt_in: RevMode, ceiling: RevMode) -> RevMode {
    if opt_in.rank() <= ceiling.rank() {
        opt_in
    } else {
        ceiling
    }
}

/// The opt-in that a run asks the patch for, or `None` when it asks
/// nothing. `None` and `Some(Off)` ask nothing.
pub fn opt_in(mode: Option<RevMode>) -> Option<RevMode> {
    mode.filter(|mode| *mode != RevMode::Off)
}

/// The vocab: 1 plus `passed`, the length of the leading run of value
/// patches that pass. [`read_mode`] counts that run.
pub fn vocab_of(passed: usize) -> u32 {
    BASE_VOCAB.saturating_add(u32::try_from(passed).unwrap_or(u32::MAX))
}

/// The length of the leading run of [`VALUE_PATCHES`] that pass in `ctx`.
///
/// It asks the patches in order, and stops at the first that fails. A
/// binary that knows a later value knows each earlier one, so no later
/// patch can pass after a failed one. A plain loop asks the patches, so
/// `harvest-verify` sees each `patched` call in this body.
fn leading_patches(ctx: &WorkflowContext) -> usize {
    let mut passed = 0;
    for patch in VALUE_PATCHES {
        if !ctx.patched(patch) {
            break;
        }
        passed += 1;
    }
    passed
}

/// Read the mode of a run or an op (hub section 2.1).
///
/// `opt_in` is the opt-in of the task or of the profile. `ceiling` reads
/// the ceiling of the harness, only inside the side effect, so replay never
/// calls it. A `child` is a fan-out child or a draw. It asks no value patch
/// and uses vocab 1 (hub section 1.3). It still asks [`UNKNOWN_PATCH`] and
/// [`COMPENSATION_PATCH`].
///
/// # Errors
///
/// Returns the error of the side effect, for example a divergence.
///
/// # Panics
///
/// Panics when history recorded a mode that this binary does not know. The
/// engine contains the panic and dispatches the task again, so a newer
/// worker can run it (hub M7). Reading it as `Off` would diverge later.
pub fn read_mode(
    ctx: &WorkflowContext,
    opt_in: Option<RevMode>,
    ceiling: impl FnOnce() -> RevMode,
    child: bool,
) -> Result<RevRun, String> {
    let Some(asked) = self::opt_in(opt_in) else {
        return Ok(RevRun::OFF);
    };
    ctx.try_wait_for_signal(REVERSIBILITY_PROBE)
        .map_err(|err| err.to_string())?;
    if !ctx.patched(REVERSIBILITY_PATCH) {
        return Ok(RevRun::OFF);
    }
    let mode = ctx
        .side_effect(MODE_SIDE_EFFECT, || effective(asked, ceiling()))
        .map_err(|err| err.to_string())?;
    match mode {
        RevMode::Off => Ok(RevRun::OFF),
        RevMode::Shadow | RevMode::Enforce => {
            let vocab = if child {
                BASE_VOCAB
            } else {
                vocab_of(leading_patches(ctx))
            };
            let unknown_outcome = ctx.patched(UNKNOWN_PATCH);
            let compensation = unknown_outcome && ctx.patched(COMPENSATION_PATCH);
            Ok(RevRun {
                mode,
                vocab,
                unknown_outcome,
                compensation,
            })
        }
        RevMode::Unknown => unknown_mode(),
    }
}

/// Fail the workflow task on a recorded mode that this binary does not
/// know. See [`read_mode`].
#[cold]
const fn unknown_mode() -> ! {
    contained_panic(
        "history recorded a reversibility mode that this binary does not know; a newer worker must run it",
    )
}

/// Fail the workflow task with `message` through the contained-panic path
/// (hub M7). The engine dispatches the task again, so a newer worker can
/// run it.
///
/// `harvest-verify` reads the `panic_display` call of this `panic!` through its
/// `[[std_free_fn]]` row. A panic ends the task and sends no command, so it
/// is not a replay hazard.
#[cold]
#[track_caller]
pub(super) const fn contained_panic(message: &str) -> ! {
    panic!("{}", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MODES: [RevMode; 4] = [
        RevMode::Off,
        RevMode::Shadow,
        RevMode::Enforce,
        RevMode::Unknown,
    ];

    #[test]
    fn the_effective_mode_is_the_lower_rank() {
        for opt_in in MODES {
            for ceiling in MODES {
                let mode = effective(opt_in, ceiling);
                assert_eq!(mode.rank(), opt_in.rank().min(ceiling.rank()));
            }
        }
        assert_eq!(
            effective(RevMode::Enforce, RevMode::Shadow),
            RevMode::Shadow
        );
        assert_eq!(effective(RevMode::Shadow, RevMode::Off), RevMode::Off);
    }

    /// Issue #3052. Phase 3 acts only in a run that passed the patch under
    /// `Enforce`. `Shadow` with the patch only records.
    #[test]
    fn phase_3_acts_only_under_enforce_with_the_patch() {
        let cases = [
            (RevMode::Off, false, false),
            (RevMode::Shadow, false, false),
            (RevMode::Shadow, true, false),
            (RevMode::Enforce, false, false),
            (RevMode::Enforce, true, true),
        ];
        for (mode, compensation, acts) in cases {
            let run = RevRun {
                mode,
                unknown_outcome: compensation,
                compensation,
                ..RevRun::OFF
            };
            assert_eq!(run.acts(), acts, "{mode:?} {compensation}");
        }
    }

    #[test]
    fn an_unknown_opt_in_takes_the_ceiling() {
        for ceiling in [RevMode::Off, RevMode::Shadow, RevMode::Enforce] {
            assert_eq!(effective(RevMode::Unknown, ceiling), ceiling);
        }
    }

    #[test]
    fn none_and_off_ask_nothing() {
        assert_eq!(opt_in(None), None);
        assert_eq!(opt_in(Some(RevMode::Off)), None);
        for mode in [RevMode::Shadow, RevMode::Enforce, RevMode::Unknown] {
            assert_eq!(opt_in(Some(mode)), Some(mode));
        }
    }

    #[test]
    fn the_harness_allows_each_mode_but_unknown() {
        assert_eq!(check_ceiling(RevMode::Off), Ok(RevMode::Off));
        assert_eq!(check_ceiling(RevMode::Shadow), Ok(RevMode::Shadow));
        assert_eq!(check_ceiling(RevMode::Enforce), Ok(RevMode::Enforce));
        assert_eq!(
            check_ceiling(RevMode::Unknown),
            Err(CeilingRefused::Unknown)
        );
    }

    #[test]
    fn the_vocab_is_one_plus_the_leading_run_that_passes() {
        assert_eq!(vocab_of(0), BASE_VOCAB);
        assert_eq!(vocab_of(3), 4);
        assert_eq!(vocab_of(usize::MAX), u32::MAX, "the vocab saturates");
        assert_eq!(vocab_of(VALUE_PATCHES.len()), BASE_VOCAB);
    }

    #[test]
    fn a_contained_panic_carries_its_message() {
        let caught = std::panic::catch_unwind(|| contained_panic("a newer worker must run it"));
        let payload = caught.expect_err("the call panics");
        let text = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied());
        assert_eq!(text, Some("a newer worker must run it"));
    }

    #[test]
    fn a_task_carries_the_mode_only_when_it_is_on() {
        assert_eq!(RevRun::OFF.task_value(), None);
        let shadow = RevRun {
            mode: RevMode::Shadow,
            ..RevRun::OFF
        };
        assert_eq!(shadow.task_value(), Some(RevMode::Shadow));
        let enforce = RevRun {
            mode: RevMode::Enforce,
            ..RevRun::OFF
        };
        assert_eq!(enforce.task_value(), Some(RevMode::Enforce));
    }
}
