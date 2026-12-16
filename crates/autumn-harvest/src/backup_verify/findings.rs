//! Finding vocabulary: the severity tiers, the finding classes and one finding.

use serde::Serialize;

use super::MAX_FINDING_SAMPLES;

// ── Severity ────────────────────────────────────────────────────────────────

/// How much an operator should care about a [`Finding`].
///
/// The whole point of this tier split is that a *correct* restore still
/// produces a long list of [`Reclaimable`](FindingSeverity::Reclaimable)
/// findings. Treating those as failures would make the drill cry wolf and
/// train operators to ignore it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingSeverity {
    /// Expected after any restore, and healed automatically by a scanner that
    /// already ships. Reported for visibility; never fails the drill.
    Reclaimable,
    /// Informational: needs operator judgement, but is not by itself proof of
    /// a broken restore.
    Advisory,
    /// A broken invariant. Starting workers against this database risks
    /// wedged or silently-wrong executions. Fails the drill.
    Incoherent,
    /// The check itself could not run, so this condition is **unknown** — not
    /// absent. Distinct from `Incoherent`: we did not determine that the
    /// restore is broken, we determined that we cannot tell. Never reported as
    /// a pass, because "we could not look" must never read as "nothing found".
    Undetermined,
}

impl std::fmt::Display for FindingSeverity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FindingSeverity {
    /// Stable lowercase name, matching the serde representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Reclaimable => "reclaimable",
            Self::Advisory => "advisory",
            Self::Incoherent => "incoherent",
            Self::Undetermined => "undetermined",
        }
    }
}

// ── Finding classes ─────────────────────────────────────────────────────────

/// A bounded catalogue of post-restore conditions this module detects.
///
/// Each class maps to exactly one [`FindingSeverity`] via [`Self::severity`].
/// [`Self::explanation`] names the shipped mechanism that heals it (for
/// `Reclaimable`) or the invariant it breaks (for `Incoherent`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum FindingClass {
    // ── Reclaimable: expected after a restore, healed by a shipped scanner ──
    /// A `RUNNING` task row whose `worker_id` has no live heartbeat — the
    /// canonical post-restore artifact.
    DeadWorkerRunningTask,
    /// A task past a per-attempt or cross-retry timeout.
    TimedOutTask,
    /// A `RUNNING` execution past its `deadline_at`/`chain_deadline_at`.
    WorkflowDeadlineExpired,
    /// A schedule frozen mid-claim with an elapsed `fire_claimed_until`.
    ExpiredScheduleClaim,
    /// An `ACTIVE` worker session whose host is gone or whose lease elapsed.
    ExpiredSessionLease,
    /// A durable mutex lock whose lease elapsed.
    ExpiredMutexLease,
    /// A completion delivery frozen `INFLIGHT`.
    ///
    /// Any `INFLIGHT` row in a restored snapshot is frozen by definition. The
    /// worker that claimed it is gone with the process. So the lease does not
    /// tell whether it is stuck.
    InflightCompletionDelivery,
    /// An external signal/cancel/await request with no recorded terminal and a
    /// target that is still resolvable — the outbox will retry it.
    PendingExternalRequest,

    // ── Incoherent: a broken invariant; do not start workers ────────────────
    /// A task-queue row whose owning execution row does not exist.
    DanglingTaskExecution,
    /// A `harvest_events` row whose owning execution row does not exist.
    DanglingEventExecution,
    /// An external request whose target execution is absent from the shard
    /// that owns it.
    ExternalTargetMissing,
    /// A parent recorded `ChildWorkflowStarted` with no terminal, but the
    /// child's execution row is absent from the child's shard.
    ChildExecutionMissing,
    /// A schedule with a claim token but a NULL `fire_claimed_until` — a torn
    /// claim pair. The scheduler's claim predicate is
    /// `fire_claim_token IS NULL OR fire_claimed_until < NOW()`, so such a row
    /// satisfies neither disjunct and the schedule never fires again.
    WedgedScheduleClaim,
    /// A parent recorded a child's terminal, but the child's own shard shows
    /// that child still non-terminal — the signature of a skewed multi-shard
    /// restore.
    ChildTerminalRolledBack,
    /// A caller recorded an external signal/cancel/await as *successfully*
    /// delivered, but the target's own shard shows no trace of the effect.
    /// This is the external-request analogue of `ChildTerminalRolledBack`. It
    /// is the signature of a target shard restored to a point before the
    /// effect landed. Resuming would silently lose an effect the caller
    /// believes already happened.
    ExternalEffectRolledBack,
    /// A sampled history no longer replays cleanly against the deployed
    /// workflow code.
    ReplayDivergence,
    /// A sampled non-terminal history replayed to a workflow *failure* under
    /// the deployed code. The recorded history contains no terminal failure.
    /// So the newly deployed handler errors where the live run did not.
    /// Resuming it fails the run immediately.
    ReplayWorkflowFailed,
    /// The source shard confirms a cross-shard completion-trigger relay
    /// delivered (issue #1401). The target execution is absent, and the
    /// target shard's restore point predates the fire. The target shard
    /// cannot hold the triggered workflow. The loss is provable, not merely
    /// likely.
    CompletionTriggerFireLost,
    /// Two `harvest_events` rows share one `(workflow_exec_id, event_id)`
    /// (issue #1839).
    ///
    /// Only the partitioned layout can hold one. Its unique constraint covers
    /// one cohort, and its insert trigger cannot see an uncommitted row. Two
    /// in-flight appends that land in two cohorts both commit. Replay of
    /// that history is ambiguous.
    DuplicateEventId,

    // ── Advisory: operator judgement ────────────────────────────────────────
    /// A caller recorded an external *signal* as delivered, and the target's
    /// shard carries a signal of that name. But the delivery carried no
    /// `idempotency_key`, so nothing proves that this exact delivery survived.
    ///
    /// The engine persists no per-delivery identity for an unkeyed signal.
    /// `SignalReceived` carries only name and payload. `harvest_signals`
    /// carries a key only when the caller supplied one. So this is a permanent
    /// precision limit of the data model, not a probe failure. Hence Advisory
    /// rather than Undetermined. A signal whose name has *no* trace at all is
    /// still reported as `ExternalEffectRolledBack`.
    ExternalEffectUnverifiable,
    /// Shards were restored to materially different points in time.
    RestorePointSkew,
    /// A sampled history could not be replayed because its workflow type is
    /// not registered in the replayer running the check.
    ReplaySkippedNoHandler,
    /// A sampled history could not be read back at all.
    HistoryUnreadable,
    /// A cross-shard reference points at a shard whose DSN was not supplied to
    /// this run, so its coherence could not be checked either way.
    UninspectedShardReference,
    /// A business-key-addressed external request (#751) that carries no
    /// execution id, so this tool cannot adjudicate its target.
    WorkflowIdTargetUnchecked,

    // ── Undetermined: the check could not run ───────────────────────────────
    /// A probe could not execute at all — most commonly a missing table,
    /// i.e. the "restore" produced an unmigrated or empty database.
    ///
    /// This is deliberately NOT advisory. A probe that never ran found nothing
    /// *because it did not look*. Reporting that as a pass is the single most
    /// dangerous false-clean a restore drill can emit.
    ProbeFailed,
    /// A recorded child terminal or delivered external effect targets an
    /// execution absent from its own shard, and no `harvest_execution_summaries`
    /// row proves retention collected it.
    ///
    /// Absence has two causes this tool cannot otherwise tell apart. One is
    /// ordinary retention, which is benign. The other is the target shard
    /// restored to a point BEFORE the target ever existed, a genuine
    /// cross-shard break. A retention summary is durable proof of the first.
    /// Without one, a silent pass would hide the second (issue #1205).
    RetentionUnproven,
    /// The source shard confirms a cross-shard completion-trigger relay
    /// delivered (issue #1401). The target execution is absent. The target
    /// shard's restore point does not rule out ordinary retention. Ordinary
    /// retention and a lost fire cannot be told apart from here.
    CompletionTriggerFireUnproven,
}

impl FindingClass {
    /// Every class, in a stable order. Used by tests and by the runbook table.
    pub const ALL: [Self; 28] = [
        Self::DeadWorkerRunningTask,
        Self::TimedOutTask,
        Self::WorkflowDeadlineExpired,
        Self::ExpiredScheduleClaim,
        Self::ExpiredSessionLease,
        Self::ExpiredMutexLease,
        Self::InflightCompletionDelivery,
        Self::PendingExternalRequest,
        Self::DanglingTaskExecution,
        Self::DanglingEventExecution,
        Self::ExternalTargetMissing,
        Self::ChildExecutionMissing,
        Self::WedgedScheduleClaim,
        Self::ChildTerminalRolledBack,
        Self::ExternalEffectRolledBack,
        Self::ReplayDivergence,
        Self::ReplayWorkflowFailed,
        Self::CompletionTriggerFireLost,
        Self::DuplicateEventId,
        Self::ExternalEffectUnverifiable,
        Self::RestorePointSkew,
        Self::ReplaySkippedNoHandler,
        Self::HistoryUnreadable,
        Self::UninspectedShardReference,
        Self::WorkflowIdTargetUnchecked,
        Self::ProbeFailed,
        Self::RetentionUnproven,
        Self::CompletionTriggerFireUnproven,
    ];

    /// The fixed severity of this class.
    ///
    /// Severity is a property of the *class*, never of the individual row. So
    /// a report never disagrees with itself about how bad a condition is.
    #[must_use]
    pub const fn severity(self) -> FindingSeverity {
        match self {
            Self::DeadWorkerRunningTask
            | Self::TimedOutTask
            | Self::WorkflowDeadlineExpired
            | Self::ExpiredScheduleClaim
            | Self::ExpiredSessionLease
            | Self::ExpiredMutexLease
            | Self::InflightCompletionDelivery
            | Self::PendingExternalRequest => FindingSeverity::Reclaimable,

            Self::DanglingTaskExecution
            | Self::DanglingEventExecution
            | Self::ExternalTargetMissing
            | Self::ChildExecutionMissing
            | Self::WedgedScheduleClaim
            | Self::ChildTerminalRolledBack
            | Self::ExternalEffectRolledBack
            | Self::ReplayDivergence
            | Self::ReplayWorkflowFailed
            | Self::CompletionTriggerFireLost
            | Self::DuplicateEventId => FindingSeverity::Incoherent,

            Self::ExternalEffectUnverifiable
            | Self::RestorePointSkew
            | Self::ReplaySkippedNoHandler
            | Self::HistoryUnreadable
            | Self::UninspectedShardReference
            | Self::WorkflowIdTargetUnchecked => FindingSeverity::Advisory,

            Self::ProbeFailed | Self::RetentionUnproven | Self::CompletionTriggerFireUnproven => {
                FindingSeverity::Undetermined
            }
        }
    }

    /// Stable `snake_case` name, matching the serde representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeadWorkerRunningTask => "dead_worker_running_task",
            Self::TimedOutTask => "timed_out_task",
            Self::WorkflowDeadlineExpired => "workflow_deadline_expired",
            Self::ExpiredScheduleClaim => "expired_schedule_claim",
            Self::WedgedScheduleClaim => "wedged_schedule_claim",
            Self::ExpiredSessionLease => "expired_session_lease",
            Self::ExpiredMutexLease => "expired_mutex_lease",
            Self::InflightCompletionDelivery => "inflight_completion_delivery",
            Self::PendingExternalRequest => "pending_external_request",
            Self::DanglingTaskExecution => "dangling_task_execution",
            Self::DanglingEventExecution => "dangling_event_execution",
            Self::ExternalTargetMissing => "external_target_missing",
            Self::ChildExecutionMissing => "child_execution_missing",
            Self::ChildTerminalRolledBack => "child_terminal_rolled_back",
            Self::ExternalEffectRolledBack => "external_effect_rolled_back",
            Self::ReplayDivergence => "replay_divergence",
            Self::ReplayWorkflowFailed => "replay_workflow_failed",
            Self::ExternalEffectUnverifiable => "external_effect_unverifiable",
            Self::RestorePointSkew => "restore_point_skew",
            Self::ReplaySkippedNoHandler => "replay_skipped_no_handler",
            Self::HistoryUnreadable => "history_unreadable",
            Self::UninspectedShardReference => "uninspected_shard_reference",
            Self::WorkflowIdTargetUnchecked => "workflow_id_target_unchecked",
            Self::ProbeFailed => "probe_failed",
            Self::RetentionUnproven => "retention_unproven",
            Self::CompletionTriggerFireLost => "completion_trigger_fire_lost",
            Self::CompletionTriggerFireUnproven => "completion_trigger_fire_unproven",
            Self::DuplicateEventId => "duplicate_event_id",
        }
    }

    /// One-line operator explanation: what heals it, or what it breaks.
    #[must_use]
    pub const fn explanation(self) -> &'static str {
        match self {
            Self::DeadWorkerRunningTask => {
                "reclaimed by the poison-pill orphan sweep once workers start (issue #367)"
            }
            Self::TimedOutTask => "reclaimed by the timeout scanner once workers start",
            Self::WorkflowDeadlineExpired => {
                "sealed TIMED_OUT by the execution-timeout scanner once workers start (issue #243)"
            }
            Self::ExpiredScheduleClaim => {
                "the claim expires and a healthy replica re-claims the slot (issue #350)"
            }
            Self::WedgedScheduleClaim => {
                "torn claim pair (token set, fire_claimed_until NULL): the scheduler's \
                 claim predicate can never match it again, so the schedule is permanently \
                 wedged and must be un-claimed by hand (issue #350)"
            }
            Self::ExpiredSessionLease => {
                "marked BROKEN by the session reclaim sweep; member activities fail \
                 non-retryably (issue #606)"
            }
            Self::ExpiredMutexLease => "reclaimed and granted to the next FIFO waiter (issue #691)",
            Self::InflightCompletionDelivery => {
                "claimed by a worker that no longer exists; re-attempted once the lease \
                 lapses. The receiver MUST dedupe on delivery_id (issue #605)"
            }
            Self::PendingExternalRequest => {
                "re-attempted by the external outbox scanner once workers start \
                 (issues #244/#492/#757)"
            }
            Self::DanglingTaskExecution => {
                "task row references an execution that does not exist — a torn restore"
            }
            Self::DanglingEventExecution => {
                "event row references an execution that does not exist — a torn restore"
            }
            Self::ExternalTargetMissing => {
                "the request's target execution is absent from the shard that owns it"
            }
            Self::ChildExecutionMissing => {
                "the parent awaits a child whose execution row is absent from its shard"
            }
            Self::ChildTerminalRolledBack => {
                "the parent recorded the child's terminal but the child's shard rolled \
                 it back — skewed multi-shard restore points"
            }
            Self::ExternalEffectRolledBack => {
                "the caller recorded this external request as delivered but the target's \
                 shard shows no trace of the effect — skewed multi-shard restore points"
            }
            Self::ReplayDivergence => {
                "this history no longer replays against the deployed workflow code"
            }
            Self::ReplayWorkflowFailed => {
                "this non-terminal history replays to a workflow error under the deployed \
                 code — resuming it would fail the run immediately"
            }
            Self::ExternalEffectUnverifiable => {
                "an unkeyed external signal of this name exists on the target, but the \
                 engine records no per-delivery identity for it, so this specific \
                 delivery cannot be proven to have survived"
            }
            Self::RestorePointSkew => "shards carry materially different newest-event timestamps",
            Self::ReplaySkippedNoHandler => {
                "no handler registered for this workflow type in the running replayer"
            }
            Self::HistoryUnreadable => "the recorded history could not be read back",
            Self::UninspectedShardReference => {
                "references a shard whose DSN was not supplied; supply every shard to \
                 check cross-shard coherence"
            }
            Self::WorkflowIdTargetUnchecked => {
                "addressed by business key (#751), so it has no execution id to \
                 look up; verify its target workflow by hand"
            }
            Self::ProbeFailed => {
                "the check could not run (a missing table usually means the restore \
                 produced an unmigrated or empty database)"
            }
            Self::RetentionUnproven => {
                "a recorded child terminal or delivered effect targets an absent \
                 execution with no retention summary on record; retention and a \
                 pre-creation rollback cannot be told apart from here"
            }
            Self::CompletionTriggerFireLost => {
                "the source shard confirms a completion-trigger relay delivered, but \
                 the target shard's restore point predates the fire, so the target \
                 execution cannot be in that snapshot -- a lost cross-shard relay \
                 (issue #1401)"
            }
            Self::CompletionTriggerFireUnproven => {
                "the source shard confirms a completion-trigger relay delivered, but \
                 the target execution is absent and the target shard's restore point \
                 does not rule out ordinary retention (issue #1401)"
            }
            Self::DuplicateEventId => {
                "two event rows share one (workflow_exec_id, event_id) in different \
                 cohorts of the partitioned layout, so replay of this history is \
                 ambiguous (issue #1839)"
            }
        }
    }
}

impl std::fmt::Display for FindingClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

// ── Findings ────────────────────────────────────────────────────────────────

/// One detected condition, aggregated by class and shard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Finding {
    /// Which condition was detected.
    pub class: FindingClass,
    /// Derived from `class`; carried explicitly so a JSON consumer does not
    /// need the class→severity table.
    pub severity: FindingSeverity,
    /// The shard this finding was observed on. `None` for cross-shard findings.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_id: Option<i32>,
    /// How many rows matched. May exceed `samples.len()`.
    pub count: u64,
    /// A bounded, deterministic prefix of matching identifiers.
    pub samples: Vec<String>,
    /// Optional human-readable qualifier.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// What heals it, or what it breaks.
    pub explanation: &'static str,
    /// True when `samples` does not enumerate the whole population.
    ///
    /// `count` is **always exact** — it comes from `COUNT(*) OVER ()`, computed
    /// before `LIMIT`. Only the sample identifiers are bounded. So `truncated`
    /// means "more rows exist than the ones listed here". It never means "the
    /// count itself is a lower bound".
    pub truncated: bool,
}

impl Finding {
    /// Builds a finding, deriving `severity`/`explanation` from `class` and
    /// clipping `samples` to [`MAX_FINDING_SAMPLES`].
    ///
    /// `truncated` is derived from `count` against the CLIPPED length, not
    /// the pre-clip one. A caller may already have bounded `samples` itself.
    /// The replay sampler caps each class's sample vector as it accumulates,
    /// independently of this constructor, while `count` keeps growing past
    /// that cap. Comparing pre-clip length alone would miss exactly that
    /// case and report `false` on a genuinely partial enumeration.
    ///
    /// A finding with NO samples at all is never inferred as truncated. A
    /// detail-only finding such as [`FindingClass::RestorePointSkew`] uses
    /// `count: 1` and `samples: vec![]`. It names one condition by `detail`,
    /// not an unlisted population, so `count` there is not a row total to
    /// truncate against. A caller with even more information -- a
    /// `LIMIT`ed query whose truncation this constructor cannot see at all
    /// -- still overrides via [`Self::with_truncated`].
    #[must_use]
    pub fn new(
        class: FindingClass,
        shard_id: Option<i32>,
        count: u64,
        samples: Vec<String>,
    ) -> Self {
        let mut samples = samples;
        samples.truncate(MAX_FINDING_SAMPLES);
        let truncated = !samples.is_empty() && count > samples.len() as u64;
        Self {
            class,
            severity: class.severity(),
            shard_id,
            count,
            samples,
            detail: None,
            explanation: class.explanation(),
            truncated,
        }
    }

    /// Attaches a human-readable qualifier.
    #[must_use]
    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Marks `samples` as a partial enumeration (`count` stays exact).
    ///
    /// ORs into the constructor-derived value rather than replacing it. A
    /// caller can only ADD truncation information this way. It can never
    /// retract the true state `new` already computed from `samples.len()`.
    #[must_use]
    pub const fn with_truncated(mut self, truncated: bool) -> Self {
        self.truncated = self.truncated || truncated;
        self
    }
}
