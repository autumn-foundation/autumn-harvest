//! The remote fences of a target (O16, issue #3039).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. A target outside the workspace is `Clean` only with a fence. A
//! fence is a predicate P that the target enforces on the forward
//! atomically. Every compensation branch leaves P false for good.
//!
//! | Fence | P | Compensation |
//! |---|---|---|
//! | `VersionCas` | `version == v0`, a write counter | At `post_version`: restore with `If-Match post_version`. At `v0`: a no-op write with `If-Match v0`, which gives `Fenced`. Else: `Conflict`. |
//! | `KeyedCreate` | the name N from the effect key is absent | At `post_version`: delete by N with `If-Match post_version`, and keep N reserved for good. Absent: a tombstone at N with `If-Absent`, which gives `Fenced`. Else: `Conflict`, and the object stays. |
//!
//! [`plan_fence`] reads the branch and the guard of a token. The kernel
//! functions [`fence_step`], [`fence_guard`] and [`fence_status`] hold the
//! rule, and `formal/verus/src/agent_reversibility.rs` proves it (V18).
//!
//! The capture checks a fence claim with [`accepted_fence`]. A claim with no
//! matching precondition on the forward is no fence, so the class of the
//! call is `Residue` at most ([`fenced_class`]). A claim of a fence that the
//! tool does not declare with `Tool::fence` is no fence either (issue
//! #3040). So the startup lint sees each fence that a capture can claim.

use super::kernel::{
    Compensation, FenceGuard, FenceStep, fence_guard, fence_status, fence_step, fenced_class,
};
use super::undo::{Classified, CompensationStatus, Fence, Precondition, UndoToken};

/// The branch and the guard of one fenced compensation (issue #3039).
///
/// Build it with [`plan_fence`]. The tool makes the write of
/// [`step`](Self::step) under [`guard`](Self::guard), atomically on the
/// target. It then reports [`status`](Self::status) with whether that guard
/// held. A `KeyedCreate` tool keeps the name N reserved after a delete, so
/// a late create at N fails for good.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FencePlan {
    step: FenceStep,
    guard: Option<Precondition>,
}

impl FencePlan {
    /// The branch of the compensation.
    #[must_use]
    pub const fn step(&self) -> FenceStep {
        self.step
    }

    /// The guard of the write. A `Conflict` writes nothing, so it has none.
    #[must_use]
    pub const fn guard(&self) -> Option<&Precondition> {
        self.guard.as_ref()
    }

    /// The status of the compensation once the guarded write `landed` or
    /// not. A guard that failed is `Conflict`: another writer moved the
    /// target, and nothing was written.
    #[must_use]
    pub const fn status(&self, landed: bool) -> CompensationStatus {
        match fence_status(self.step, landed) {
            Compensation::Restored => CompensationStatus::Restored,
            Compensation::Fenced => CompensationStatus::Fenced,
            // The kernel gives no other status for a fence step.
            _ => CompensationStatus::Conflict,
        }
    }
}

/// The plan of the fenced compensation of `token` (V18, issue #3039).
///
/// `before` is the pre-call version that the capture read, or `None` when
/// the target was absent, as at the name N of a `KeyedCreate`. `current`
/// is what the target holds now, read in the same way. The post-call
/// version comes from the token.
///
/// - At the post-call version, the step is [`FenceStep::Undo`], guarded by
///   `If-Match post_version`.
/// - At the pre-call state, the step is [`FenceStep::Bump`], guarded by
///   `If-Match v0`, or by `If-Absent` at the forward key of the token.
/// - Else the step is [`FenceStep::Conflict`], with no guard.
///
/// A token with no post-call version never reads as at it. Returns `None`
/// for a token with no remote fence, which has no fenced compensation.
#[must_use]
pub fn plan_fence(
    token: &UndoToken,
    before: Option<&str>,
    current: Option<&str>,
) -> Option<FencePlan> {
    if !super::kernel::remote_fence(token.fence()) {
        return None;
    }
    let post = token.post_version();
    let at_post = post.is_some() && current == post;
    let at_before = current == before;
    let step = fence_step(at_post, at_before);
    let guard = match fence_guard(step) {
        Some(FenceGuard::Post) => post.map(|version| Precondition::IfMatch {
            version: version.to_owned(),
        }),
        Some(FenceGuard::Before) => Some(before.map_or_else(
            || Precondition::IfAbsent {
                name: token.key().to_owned(),
            },
            |version| Precondition::IfMatch {
                version: version.to_owned(),
            },
        )),
        None => None,
    };
    Some(FencePlan { step, guard })
}

/// The fence of `classified` that the harness accepts (issue #3039).
///
/// A fence counts only when the forward carries its predicate. A
/// `VersionCas` claim needs an `If-Match` precondition. A `KeyedCreate`
/// claim needs an `If-Absent` precondition at the name `forward_key`, so
/// each call has its own name. [`plan_fence`] puts its tombstone at the
/// key of the token. A longer name that only holds the key would stay
/// free, and a late forward could still create it. `HarnessHistory` fences
/// only the workspace, and a captured call never uses the workspace. So
/// each other claim reads as [`Fence::None`].
///
/// A claim counts only when it equals `declared`, the fence of
/// `Tool::fence` (issue #3040). The startup lint and the conformance kit
/// read the declaration, so an undeclared claim has no proof.
#[must_use]
fn accepted_fence(classified: &Classified, forward_key: &str, declared: Fence) -> Fence {
    if classified.fence() != declared {
        return Fence::None;
    }
    sent_fence(classified.precondition(), forward_key, declared)
}

/// The fence that the precondition `sent` proves for the declared fence
/// `declared` of a call with `forward_key`.
///
/// The effect route reads it to check the fence that a token claims. A
/// token that claims a remote fence must claim this one, so a claim with
/// no predicate on the forward never skips a readback.
#[must_use]
pub fn sent_fence(sent: Option<&Precondition>, forward_key: &str, declared: Fence) -> Fence {
    match (declared, sent) {
        (Fence::VersionCas, Some(Precondition::IfMatch { .. })) => Fence::VersionCas,
        (Fence::KeyedCreate, Some(Precondition::IfAbsent { name })) if name == forward_key => {
            Fence::KeyedCreate
        }
        _ => Fence::None,
    }
}

/// The capture `classified` with the fence that the harness accepts and
/// the class under it (issue #3039).
///
/// A target with no accepted fence is `Residue` at most. The class never
/// goes up. `declared` is the fence that the tool declares.
#[must_use]
pub fn fenced(classified: Classified, forward_key: &str, declared: Fence) -> Classified {
    let fence = accepted_fence(&classified, forward_key, declared);
    let class = fenced_class(classified.class(), fence);
    classified.with_fence(fence).with_class(class)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reversibility::kernel::remote_fence;
    use crate::reversibility::{Inverse, Reversibility, TargetRef, effect_key, kernel::KeyPurpose};

    const FENCES: [Fence; 5] = [
        Fence::None,
        Fence::VersionCas,
        Fence::KeyedCreate,
        Fence::HarnessHistory,
        Fence::Unknown,
    ];

    const CLASSES: [Reversibility; 4] = [
        Reversibility::Clean,
        Reversibility::Residue,
        Reversibility::Irreversible,
        Reversibility::Unknown,
    ];

    fn target() -> TargetRef {
        TargetRef::new("remote:1").expect("a short target")
    }

    fn if_match(version: &str) -> Precondition {
        Precondition::IfMatch {
            version: version.to_owned(),
        }
    }

    /// The rank of a class, as the gate orders it.
    const fn rank(class: Reversibility) -> u8 {
        match class {
            Reversibility::Clean => 0,
            Reversibility::Residue => 1,
            Reversibility::Irreversible => 2,
            Reversibility::Unknown => 3,
        }
    }

    /// Issue #3039 (O16). Only `VersionCas` and `KeyedCreate` fence a
    /// remote target.
    #[test]
    fn only_a_version_cas_or_a_keyed_create_is_a_remote_fence() {
        for fence in FENCES {
            let expected = matches!(fence, Fence::VersionCas | Fence::KeyedCreate);
            assert_eq!(remote_fence(fence), expected, "{fence:?}");
        }
    }

    /// Issue #3039 (V18). A remote target is `Clean` only with a fence,
    /// else `Residue`. The cap never raises a class, and it changes no
    /// other class.
    #[test]
    fn a_target_is_clean_only_with_a_fence() {
        for class in CLASSES {
            for fence in FENCES {
                let capped = fenced_class(class, fence);
                assert!(rank(capped) >= rank(class), "{class:?} {fence:?}");
                let expected = match class {
                    Reversibility::Clean if !remote_fence(fence) => Reversibility::Residue,
                    other => other,
                };
                assert_eq!(capped, expected, "{class:?} {fence:?}");
            }
        }
    }

    /// Issue #3039 (V18). The branch over its whole input space: undo only
    /// at the post-call version, bump only at the pre-call state, and a
    /// conflict otherwise. Only a branch that writes has a guard.
    #[test]
    fn the_fence_branch_over_its_whole_input_space() {
        let cases = [
            (true, false, FenceStep::Undo, Some(FenceGuard::Post)),
            (false, true, FenceStep::Bump, Some(FenceGuard::Before)),
            (false, false, FenceStep::Conflict, None),
            (true, true, FenceStep::Conflict, None),
        ];
        for (at_post, at_before, step, guard) in cases {
            assert_eq!(
                fence_step(at_post, at_before),
                step,
                "{at_post} {at_before}"
            );
            assert_eq!(fence_guard(step), guard, "{step:?}");
        }
        let statuses = [
            (FenceStep::Undo, true, Compensation::Restored),
            (FenceStep::Undo, false, Compensation::Conflict),
            (FenceStep::Bump, true, Compensation::Fenced),
            (FenceStep::Bump, false, Compensation::Conflict),
            (FenceStep::Conflict, true, Compensation::Conflict),
            (FenceStep::Conflict, false, Compensation::Conflict),
        ];
        for (step, landed, status) in statuses {
            assert_eq!(fence_status(step, landed), status, "{step:?} {landed}");
        }
    }

    fn token(fence: Fence, post: Option<&str>) -> UndoToken {
        let token = UndoToken::new("ah1f-key", target(), Inverse::Restore).with_fence(fence);
        match post {
            Some(post) => token.with_post_version(post),
            None => token,
        }
    }

    /// Issue #3039. The plan of a `VersionCas` token: restore at the post
    /// version, bump at `v0`, and a conflict elsewhere.
    #[test]
    fn a_version_cas_plan_follows_the_table() {
        let token = token(Fence::VersionCas, Some("4"));
        let plan = |current: &str| plan_fence(&token, Some("3"), Some(current)).expect("a plan");
        let at_post = plan("4");
        assert_eq!(at_post.step(), FenceStep::Undo);
        assert_eq!(at_post.guard(), Some(&if_match("4")));
        assert_eq!(at_post.status(true), CompensationStatus::Restored);
        assert_eq!(at_post.status(false), CompensationStatus::Conflict);
        let at_before = plan("3");
        assert_eq!(at_before.step(), FenceStep::Bump);
        assert_eq!(at_before.guard(), Some(&if_match("3")));
        assert_eq!(at_before.status(true), CompensationStatus::Fenced);
        let moved = plan("5");
        assert_eq!(moved.step(), FenceStep::Conflict);
        assert_eq!(moved.guard(), None);
        assert_eq!(moved.status(true), CompensationStatus::Conflict);
    }

    /// Issue #3039. The plan of a `KeyedCreate` token: delete at the post
    /// version, a tombstone at the absent key name, and a conflict
    /// elsewhere.
    #[test]
    fn a_keyed_create_plan_follows_the_table() {
        let token = token(Fence::KeyedCreate, Some("1"));
        let plan = |current: Option<&str>| plan_fence(&token, None, current).expect("a plan");
        let at_post = plan(Some("1"));
        assert_eq!(at_post.step(), FenceStep::Undo);
        assert_eq!(at_post.guard(), Some(&if_match("1")));
        let absent = plan(None);
        assert_eq!(absent.step(), FenceStep::Bump);
        let at_key = Precondition::IfAbsent {
            name: "ah1f-key".to_owned(),
        };
        assert_eq!(absent.guard(), Some(&at_key));
        assert_eq!(plan(Some("2")).step(), FenceStep::Conflict);
    }

    /// Issue #3039. A token with no post-call version never undoes, and a
    /// post version equal to `v0` breaks the counter rule, so it conflicts.
    /// A token with no remote fence has no plan.
    #[test]
    fn a_plan_never_undoes_without_a_distinct_post_version() {
        let open = token(Fence::VersionCas, None);
        let plan = plan_fence(&open, Some("3"), Some("4")).expect("a plan");
        assert_eq!(plan.step(), FenceStep::Conflict);
        let plan = plan_fence(&open, Some("3"), Some("3")).expect("a plan");
        assert_eq!(plan.step(), FenceStep::Bump);
        let same = token(Fence::VersionCas, Some("3"));
        let plan = plan_fence(&same, Some("3"), Some("3")).expect("a plan");
        assert_eq!(plan.step(), FenceStep::Conflict);
        for fence in [Fence::None, Fence::HarnessHistory, Fence::Unknown] {
            assert_eq!(
                plan_fence(&token(fence, Some("4")), Some("3"), Some("4")),
                None
            );
        }
    }

    /// Issue #3039. The harness accepts a fence only with the predicate of
    /// its kind on the forward, and a `KeyedCreate` name that is the
    /// forward key. The plan fences at the key, so a longer name that only
    /// holds the key has no fence. A tombstone at the key leaves it free.
    #[test]
    fn a_fence_counts_only_with_its_precondition() {
        let key = effect_key(KeyPurpose::Forward, "run-1", 0, "c1");
        let at_key = Precondition::IfAbsent { name: key.clone() };
        let other = Precondition::IfAbsent {
            name: "obj/1".to_owned(),
        };
        let holds_key = Precondition::IfAbsent {
            name: format!("obj/{key}"),
        };
        let clean = || Classified::new(Reversibility::Clean, target());
        let cases = [
            (
                clean()
                    .with_fence(Fence::VersionCas)
                    .with_precondition(if_match("3")),
                Fence::VersionCas,
            ),
            (clean().with_fence(Fence::VersionCas), Fence::None),
            (
                clean()
                    .with_fence(Fence::VersionCas)
                    .with_precondition(at_key.clone()),
                Fence::None,
            ),
            (
                clean()
                    .with_fence(Fence::KeyedCreate)
                    .with_precondition(at_key),
                Fence::KeyedCreate,
            ),
            (
                clean()
                    .with_fence(Fence::KeyedCreate)
                    .with_precondition(other),
                Fence::None,
            ),
            (
                clean()
                    .with_fence(Fence::KeyedCreate)
                    .with_precondition(holds_key),
                Fence::None,
            ),
            (
                clean()
                    .with_fence(Fence::KeyedCreate)
                    .with_precondition(if_match("3")),
                Fence::None,
            ),
            (
                clean()
                    .with_fence(Fence::HarnessHistory)
                    .with_precondition(if_match("3")),
                Fence::None,
            ),
            (clean().with_precondition(if_match("3")), Fence::None),
        ];
        for (classified, fence) in cases {
            let declared = classified.fence();
            let accepted = accepted_fence(&classified, &key, declared);
            assert_eq!(accepted, fence, "{classified:?}");
            let capped = fenced(classified.clone(), &key, declared);
            assert_eq!(capped.fence(), fence, "{classified:?}");
            assert_eq!(capped.class(), fenced_class(Reversibility::Clean, fence));
            assert_eq!(capped.precondition(), classified.precondition());
        }
    }

    /// Issue #3040. A claim counts only when the tool declares the same
    /// fence. A claim of another fence, or of a fence that the tool does
    /// not declare, reads as no fence, and the class is `Residue`.
    #[test]
    fn a_fence_counts_only_when_the_tool_declares_it() {
        let key = effect_key(KeyPurpose::Forward, "run-1", 0, "c1");
        let at_key = Precondition::IfAbsent { name: key.clone() };
        let clean = || Classified::new(Reversibility::Clean, target());
        let cas = clean()
            .with_fence(Fence::VersionCas)
            .with_precondition(if_match("3"));
        let keyed = clean()
            .with_fence(Fence::KeyedCreate)
            .with_precondition(at_key);
        for (claim, declared, fence) in [
            (cas.clone(), Fence::VersionCas, Fence::VersionCas),
            (cas.clone(), Fence::None, Fence::None),
            (cas, Fence::KeyedCreate, Fence::None),
            (keyed.clone(), Fence::KeyedCreate, Fence::KeyedCreate),
            (keyed, Fence::VersionCas, Fence::None),
        ] {
            let capped = fenced(claim.clone(), &key, declared);
            assert_eq!(capped.fence(), fence, "{claim:?} {declared:?}");
            assert_eq!(capped.class(), fenced_class(Reversibility::Clean, fence));
        }
    }
}
