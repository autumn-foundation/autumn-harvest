//! The replay tally, the verdict and the per-shard and fleet reports.

use jiff::Timestamp;
use serde::Serialize;
use std::collections::BTreeMap;

use super::{Finding, FindingClass, FindingSeverity};

// ── Replay summary ──────────────────────────────────────────────────────────

/// Outcome tally for the sampled-history replay check.
///
/// The `skipped_no_handler` field stops the report from claiming verified
/// replay-safety when it registered no workflow handlers. That failure mode
/// makes a "clean" verdict a lie. See [`ReplaySummary::verified`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct ReplaySummary {
    /// Histories selected for replay.
    pub sampled: u64,
    /// Replayed with no divergence.
    pub clean: u64,
    /// Replayed and diverged.
    pub divergent: u64,
    /// Replayed and the workflow function returned an error.
    ///
    /// Distinct from `divergent`: the history is faithfully reproduced, but the
    /// deployed handler errors where the (non-terminal) recorded run had not.
    /// Resuming such a run fails it immediately, so this is a failed
    /// verification, not a clean one.
    pub failed: u64,
    /// Not replayed: the workflow type has no registered handler.
    pub skipped_no_handler: u64,
    /// Not replayed: the history could not be read back.
    pub unreadable: u64,
}

impl ReplaySummary {
    /// True when at least one history was actually replayed, AND every
    /// sampled history that reached this check was actually read.
    ///
    /// A run whose samples were all skipped has verified *nothing* about
    /// replay-safety, and the report says so rather than implying a pass.
    /// `unreadable > 0` is the same failure in a different shape. Those
    /// histories were selected for replay and never read at all. A report
    /// that still said `true` here would overstate coverage in exactly the
    /// field an operator reads as "check (a) actually ran" (issue #1205).
    /// `HistoryUnreadable` stays advisory-severity — one unreadable history
    /// among many replayed must not fail the drill — but it must not read as
    /// full coverage either.
    #[must_use]
    pub const fn verified(&self) -> bool {
        self.unreadable == 0 && (self.clean > 0 || self.divergent > 0 || self.failed > 0)
    }

    /// Folds another summary into this one.
    pub const fn merge(&mut self, other: Self) {
        self.sampled += other.sampled;
        self.clean += other.clean;
        self.divergent += other.divergent;
        self.failed += other.failed;
        self.skipped_no_handler += other.skipped_no_handler;
        self.unreadable += other.unreadable;
    }
}

// ── Status ──────────────────────────────────────────────────────────────────

/// The overall verdict of a restore drill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyStatus {
    /// Nothing at all was detected.
    Clean,
    /// Only reclaimable/advisory findings: the restore is resumable and the
    /// shipped scanners will heal what remains. This is the *normal* outcome
    /// of a correct restore.
    ResumableWithReclaim,
    /// At least one broken invariant. Do not start workers.
    Incoherent,
    /// At least one shard could not be inspected, so the verdict could not be
    /// determined. Never mistaken for a pass.
    Unavailable,
}

impl VerifyStatus {
    /// Stable `snake_case` name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::ResumableWithReclaim => "resumable_with_reclaim",
            Self::Incoherent => "incoherent",
            Self::Unavailable => "unavailable",
        }
    }
}

impl std::fmt::Display for VerifyStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Resolves the overall status from the observed findings.
///
/// `Unavailable` wins over everything. A partially-inspected fleet cannot be
/// declared resumable. Reporting an unreachable shard as `Clean` is exactly
/// the false assurance a restore drill exists to prevent.
#[must_use]
pub fn classify_status<'a>(
    findings: impl IntoIterator<Item = &'a Finding>,
    any_shard_unreachable: bool,
) -> VerifyStatus {
    // "Could not determine" always wins, from either source: an unreachable
    // shard, or a probe that failed to run. Both mean the drill did not
    // actually look, and a pass verdict would be a lie.
    let mut incoherent = false;
    let mut any = false;
    for finding in findings {
        match finding.severity {
            FindingSeverity::Undetermined => return VerifyStatus::Unavailable,
            FindingSeverity::Incoherent => incoherent = true,
            FindingSeverity::Reclaimable | FindingSeverity::Advisory => {}
        }
        any = true;
    }
    if any_shard_unreachable {
        return VerifyStatus::Unavailable;
    }
    if incoherent {
        return VerifyStatus::Incoherent;
    }
    if any {
        VerifyStatus::ResumableWithReclaim
    } else {
        VerifyStatus::Clean
    }
}

// ── Reports ─────────────────────────────────────────────────────────────────

/// Per-shard half of a [`RestoreVerifyReport`].
#[derive(Debug, Clone, Serialize)]
pub struct ShardVerifyReport {
    /// The shard id this DSN was inspected as.
    pub shard_id: i32,
    /// The DSN with any password redacted.
    pub dsn: String,
    /// False when the shard could not be inspected at all.
    pub reachable: bool,
    /// Why the shard could not be inspected.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unreachable_reason: Option<String>,
    /// Newest `harvest_events.timestamp` observed — the restore-point proxy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_event_at: Option<Timestamp>,
    /// Count of non-terminal (`RUNNING`/`PAUSED`) executions.
    ///
    /// `None` when the count probe itself failed — never `0`, which would read
    /// as a drained fleet. A failure also raises `probe_failed`, so the shard
    /// is `Undetermined` rather than falsely clean.
    pub non_terminal_executions: Option<u64>,
    /// Replay tally for this shard's sampled histories.
    pub replay: ReplaySummary,
    /// Findings observed on this shard.
    pub findings: Vec<Finding>,
}

impl ShardVerifyReport {
    /// Builds an `unreachable` shard report.
    #[must_use]
    pub fn unreachable(shard_id: i32, dsn: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            shard_id,
            dsn: dsn.into(),
            reachable: false,
            unreachable_reason: Some(reason.into()),
            latest_event_at: None,
            non_terminal_executions: None,
            replay: ReplaySummary::default(),
            findings: Vec::new(),
        }
    }
}

/// The machine-readable resumability report.
#[derive(Debug, Clone, Serialize)]
pub struct RestoreVerifyReport {
    /// When the drill ran.
    pub generated_at: Timestamp,
    /// The overall verdict.
    pub status: VerifyStatus,
    /// Per-shard detail.
    pub shards: Vec<ShardVerifyReport>,
    /// Findings that span shards (child/target coherence, restore-point skew).
    pub cross_shard: Vec<Finding>,
    /// Largest pairwise difference between shards' newest-event timestamps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restore_point_skew_secs: Option<i64>,
    /// Fleet-wide replay tally.
    pub replay: ReplaySummary,
    /// Whether check (a) — replay — actually ran on anything.
    ///
    /// Surfaced at the top level so a JSON consumer can gate on it without
    /// re-deriving [`ReplaySummary::verified`]. `false` means the `status`
    /// verdict says nothing about whether the deployed workflow code still
    /// replays these histories. The shipped `harvest` CLI links no application
    /// handlers, so it always reports `false` (see the runbook's "Replay
    /// honesty" section).
    pub replay_verified: bool,
    /// Count of findings per severity, for a one-line summary.
    pub totals_by_severity: BTreeMap<String, u64>,
}

impl RestoreVerifyReport {
    /// Assembles a report from per-shard results, deriving status and totals.
    #[must_use]
    pub fn assemble(
        generated_at: Timestamp,
        shards: Vec<ShardVerifyReport>,
        cross_shard: Vec<Finding>,
    ) -> Self {
        let any_unreachable = shards.iter().any(|s| !s.reachable);
        let mut replay = ReplaySummary::default();
        let mut totals_by_severity: BTreeMap<String, u64> = BTreeMap::new();
        for shard in &shards {
            replay.merge(shard.replay);
            for finding in &shard.findings {
                *totals_by_severity
                    .entry(finding.severity.as_str().to_string())
                    .or_default() += 1;
            }
        }
        for finding in &cross_shard {
            *totals_by_severity
                .entry(finding.severity.as_str().to_string())
                .or_default() += 1;
        }
        let all = shards
            .iter()
            .flat_map(|s| s.findings.iter())
            .chain(cross_shard.iter());
        let status = classify_status(all, any_unreachable);
        let restore_point_skew_secs = compute_skew(shards.iter().map(|s| s.latest_event_at));
        Self {
            generated_at,
            status,
            shards,
            cross_shard,
            restore_point_skew_secs,
            replay_verified: replay.verified(),
            replay,
            totals_by_severity,
        }
    }

    /// Every finding, shard-local first then cross-shard.
    pub fn all_findings(&self) -> impl Iterator<Item = &Finding> {
        self.shards
            .iter()
            .flat_map(|s| s.findings.iter())
            .chain(self.cross_shard.iter())
    }

    /// True when the report contains a finding of the given class.
    #[must_use]
    pub fn detected(&self, class: FindingClass) -> bool {
        self.all_findings().any(|f| f.class == class)
    }

    /// Process exit code.
    ///
    /// - `0`: resumable (clean, or only reclaimable/advisory findings).
    /// - `1`: a broken invariant. Do not start workers.
    /// - `2`: the drill could not determine an answer (a shard was unreachable).
    ///
    /// `2` is deliberately distinct from `1`. "We found a problem" and "we
    /// could not tell" demand different operator responses. Collapsing them
    /// lets a connection failure masquerade as a clean bill of health on retry.
    #[must_use]
    pub const fn exit_code(&self) -> i32 {
        match self.status {
            VerifyStatus::Clean | VerifyStatus::ResumableWithReclaim => 0,
            VerifyStatus::Incoherent => 1,
            VerifyStatus::Unavailable => 2,
        }
    }
}

/// Largest pairwise gap, in seconds, between the supplied restore-point
/// proxies. `None` when fewer than two shards reported a timestamp.
#[must_use]
pub fn compute_skew(latest: impl IntoIterator<Item = Option<Timestamp>>) -> Option<i64> {
    let mut seen: Vec<Timestamp> = latest.into_iter().flatten().collect();
    if seen.len() < 2 {
        return None;
    }
    seen.sort_unstable();
    let first = *seen.first()?;
    let last = *seen.last()?;
    Some((last - first).as_secs().abs())
}

// ── Completion-trigger fire routing and adjudication (pure) ────────────────
//
// `completion_trigger.rs::relay_gate_checked_start` relays a completion
// trigger across two shards. It uses two independent transactions. The
// source deletes its outbox row only after the target start commits. Or, an
// any-state existence check finds the target already there. A restore can
// skew the two shards to different points in time. This can leave the
// source shard confirming a delivery the target shard never received
// (issue #1401).
