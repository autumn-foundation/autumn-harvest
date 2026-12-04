//! The migration phase machine.

// ── The phase machine ────────────────────────────────────────────────────────

/// Where one migration has got to. Persisted as `harvest_shard_migrations.phase`
/// on the **source** shard — the database that stays authoritative right up to
/// the cutover commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationPhase {
    /// Opened; nothing copied yet.
    Pending,
    /// The target holds a staged, inert `MIGRATING` copy.
    Copied,
    /// The staged copy passed replay verification.
    Verified,
    /// **The point of no return.** The source is sealed and forwards; the
    /// target is authoritative but not yet claimable.
    Committed,
    /// The target is `RUNNING` and the migration is finished.
    Done,
    /// Abandoned before cutover; the source was never touched.
    Aborted,
}

impl MigrationPhase {
    /// The value stored in `harvest_shard_migrations.phase`.
    #[must_use]
    pub const fn as_db(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Copied => "COPIED",
            Self::Verified => "VERIFIED",
            Self::Committed => "COMMITTED",
            Self::Done => "DONE",
            Self::Aborted => "ABORTED",
        }
    }

    /// Parse a stored phase. `None` for anything unrecognised, which a caller
    /// must treat as "do not touch this row" rather than as any known phase.
    #[must_use]
    pub fn from_db(raw: &str) -> Option<Self> {
        match raw {
            "PENDING" => Some(Self::Pending),
            "COPIED" => Some(Self::Copied),
            "VERIFIED" => Some(Self::Verified),
            "COMMITTED" => Some(Self::Committed),
            "DONE" => Some(Self::Done),
            "ABORTED" => Some(Self::Aborted),
            _ => None,
        }
    }

    /// Has this migration passed the single atomic cutover commit?
    ///
    /// Past it the source is sealed. So "the source is no longer quiescent" is
    /// not a reason to stop. The only correct move is forward.
    #[must_use]
    pub const fn is_past_cutover(self) -> bool {
        matches!(self, Self::Committed | Self::Done)
    }
}

/// What a resume sweep sees when it finds a migration row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationObservation {
    /// The row's persisted phase.
    pub phase: MigrationPhase,
    /// Whether the **source** execution still satisfies
    /// [`assess_quiescence`](crate::shard_rebalance::assess_quiescence).
    /// Ignored past the cutover, where the source is sealed by definition.
    pub source_still_quiescent: bool,
}

/// The single next step for a migration row. Pure, so every kill point resumes
/// deterministically.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationAction {
    /// (Re-)stage the copy on the target. Idempotent: a partial prior copy is
    /// discarded first, which is safe because a pre-cutover target copy is
    /// inert.
    StageCopy,
    /// Replay-verify the staged copy against the source.
    Verify,
    /// Re-check quiescence and commit the cutover.
    Cutover,
    /// Flip the target from `MIGRATING` to `RUNNING` and restore its parked
    /// workflow task. Idempotent.
    ActivateTarget,
    /// Abandon before cutover, leaving the source untouched.
    Abort,
    /// Nothing left to do; the row may be retired.
    Retire,
}

/// The kill-point contract, in pure form.
///
/// | Phase at crash | Action | Source authoritative? |
/// |---|---|---|
/// | `Pending` | re-stage | yes |
/// | `Copied` | verify | yes |
/// | `Verified` | cutover | yes |
/// | `Committed` | activate the target | **no** — the target is |
/// | `Done` / `Aborted` | retire | — |
///
/// Only `Verified → Committed` changes who is authoritative, and it is a
/// single-statement commit on one database.
#[must_use]
pub const fn next_migration_action(obs: &MigrationObservation) -> MigrationAction {
    match obs.phase {
        MigrationPhase::Done | MigrationPhase::Aborted => MigrationAction::Retire,
        // Past the cutover the source is sealed; rolling back would strand the
        // run on a shard that no longer claims it.
        MigrationPhase::Committed => MigrationAction::ActivateTarget,
        _ if !obs.source_still_quiescent => MigrationAction::Abort,
        MigrationPhase::Pending => MigrationAction::StageCopy,
        MigrationPhase::Copied => MigrationAction::Verify,
        MigrationPhase::Verified => MigrationAction::Cutover,
    }
}
