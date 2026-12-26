use super::activity::activity_precedence_for_facts;
use super::workflow_task::{
    TIMER_OWNERSHIP_TOLERANCE_SECONDS, WAKE_REPEND_MIN_GAP_SECONDS, timer_owns_the_wake,
    wake_source_repended_this_row,
};
use super::*;
use jiff::Timestamp;

fn t(secs: i64) -> Timestamp {
    Timestamp::new(1_800_000_000 + secs, 0).unwrap()
}

/// `kind()` and the serialized `blocked_on.type` are two independent
/// spellings of one bounded vocabulary. The CLI renderer and the runbook
/// key on the wire tag. Internal callers key on `kind()`. A hand-written
/// `kind()` that disagrees with serde's derived tag splits that vocabulary
/// in two. So this test pins them together for every variant.
#[test]
fn kind_matches_the_serialized_wire_tag_for_every_variant() {
    for verdict in &all_verdicts() {
        let wire = serde_json::to_value(verdict).expect("verdict serializes");
        assert_eq!(
            wire["type"].as_str().expect("tagged with `type`"),
            verdict.kind(),
            "kind() drifted from the wire tag for {verdict:?}"
        );
    }
}

/// One instance of EVERY `BlockedOn` variant. `kind()` is exhaustively
/// matched (no catch-all), so a new variant is a compile error there.
/// This list makes the two pins in this module cover it too.
fn all_verdicts() -> Vec<BlockedOn> {
    vec![
        BlockedOn::HealthyInProgress,
        BlockedOn::NoPendingWork,
        BlockedOn::NonDeterminismBlocked {
            since: t(-180),
            reason: Some("activity mismatch at event 7".to_string()),
            block_count: 4,
        },
        BlockedOn::NonDeterminismBlocked {
            since: t(-180),
            reason: None,
            block_count: 1,
        },
        BlockedOn::ActivityNoWorker {
            activity_name: Some("charge".to_string()),
            queue: "payments".to_string(),
        },
        BlockedOn::WorkflowNoWorker {
            queue: "default".to_string(),
        },
        BlockedOn::Paused {
            actor: None,
            since: Some(t(-60)),
        },
        BlockedOn::SleepingTimer { fires_at: t(60) },
    ]
}

/// `summarize` and `summarize_activity_cause` used to be MUTUALLY
/// recursive through their two catch-all arms. So a variant new to both
/// overflowed the stack instead of returning a string. Every variant must
/// now summarize in bounded time, including one that no explicit arm owns.
#[test]
fn every_verdict_summarizes_without_recursing() {
    let verdicts = all_verdicts();
    for verdict in &verdicts {
        let summary = summarize(verdict);
        assert!(
            !summary.is_empty(),
            "{} must summarize to a non-empty line",
            verdict.kind()
        );
    }
    // The nd-block summary is operator-actionable: it names the recorded
    // divergence and the remediation.
    let summary = summarize(&verdicts[2]);
    assert!(
        summary.contains("activity mismatch at event 7"),
        "{summary}"
    );
    assert!(summary.contains("rolled back"), "{summary}");
    // ... and stays coherent when the engine recorded no reason.
    let bare = summarize(&verdicts[3]);
    assert!(!bare.contains("recorded divergence"), "{bare}");
}

/// A due, unimpeded, single-attempt PENDING activity on a covered queue.
fn healthy_activity() -> PendingActivityFacts {
    PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: "email".to_string(),
        task_state: "PENDING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: None,
        scheduled_at: t(-10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    }
}

/// A row a worker already holds, claimed by a worker that is winding down.
fn held_by_draining_claimant() -> PendingActivityFacts {
    PendingActivityFacts {
        task_state: "RUNNING".to_string(),
        // The queue has no *claimable* poller: the only worker on it has
        // begun graceful shutdown, so it claims nothing new.
        has_live_worker: false,
        // ...but that same worker is still draining its in-flight work, and
        // this row is part of it.
        claimant_is_live: Some(true),
        ..healthy_activity()
    }
}

/// A draining claimant is still finishing the work it already holds.
///
/// `Worker::run` marks a worker `Draining` **before** awaiting
/// `drain_in_flight`. So for the whole drain window, a held row progresses,
/// though that worker can claim nothing new. Claim eligibility is the
/// wrong question for held work.
#[test]
fn held_row_with_a_draining_claimant_is_still_progressing() {
    assert_eq!(
        classify_pending_activity(&held_by_draining_claimant(), t(0)),
        BlockedOn::HealthyInProgress
    );
}

/// The orphan case is unchanged: the claimant itself is gone.
#[test]
fn held_row_whose_claimant_is_gone_is_still_an_orphan() {
    let facts = PendingActivityFacts {
        claimant_is_live: Some(false),
        ..held_by_draining_claimant()
    };
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::ActivityNoWorker {
            queue: "email".to_string(),
            activity_name: Some("send_email".to_string()),
        }
    );
}

/// An unidentifiable claimant falls back to queue-level coverage, exactly
/// as before this distinction existed.
#[test]
fn held_row_without_an_identifiable_claimant_falls_back_to_coverage() {
    let orphaned = PendingActivityFacts {
        claimant_is_live: None,
        ..held_by_draining_claimant()
    };
    assert_eq!(
        classify_pending_activity(&orphaned, t(0)),
        BlockedOn::ActivityNoWorker {
            queue: "email".to_string(),
            activity_name: Some("send_email".to_string()),
        }
    );
    let covered = PendingActivityFacts {
        has_live_worker: true,
        ..orphaned
    };
    assert_eq!(
        classify_pending_activity(&covered, t(0)),
        BlockedOn::HealthyInProgress
    );
}

/// A PENDING row is unaffected: nothing holds it, so the claim question is
/// the only one that matters and a draining fleet cannot claim it.
#[test]
fn pending_row_still_uses_claim_eligibility_not_the_claimant() {
    let facts = PendingActivityFacts {
        task_state: "PENDING".to_string(),
        has_live_worker: false,
        // Meaningless for an unheld row, and must not rescue it.
        claimant_is_live: Some(true),
        ..healthy_activity()
    };
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::ActivityNoWorker {
            queue: "email".to_string(),
            activity_name: Some("send_email".to_string()),
        }
    );
}

/// The same distinction for the run's OWN workflow task row: a decision
/// cycle executing on a draining worker is progressing, not wedged.
#[test]
fn claimed_workflow_task_with_a_draining_claimant_is_progressing() {
    let facts = WorkflowTaskFacts {
        state: "RUNNING".to_string(),
        has_worker: true,
        has_live_worker: false,
        claimant_is_live: Some(true),
        ..wf_task()
    };
    assert_eq!(workflow_task_hard_impediment(&facts), None);
    assert_eq!(
        classify_workflow_task(&facts),
        Some(BlockedOn::HealthyInProgress)
    );

    // The genuine orphan is unchanged.
    let orphan = WorkflowTaskFacts {
        claimant_is_live: Some(false),
        ..facts
    };
    assert_eq!(
        workflow_task_hard_impediment(&orphan),
        Some(BlockedOn::WorkflowNoWorker {
            queue: "default".to_string()
        })
    );
}

/// A half-open breaker is recovering on its own -- a probe is admitted (or
/// already in flight) and it closes on success. It must NOT be described
/// like an operator-forced-open breaker, which admits no probe on any timer
/// and genuinely needs a manual `force-close`.
#[test]
fn half_open_circuit_is_not_described_as_operator_forced() {
    let half_open = BlockedOn::ActivityCircuitOpen {
        activity_name: "charge_card".to_string(),
        phase: BlockingCircuitPhase::HalfOpen,
        forced_open: false,
        cooldown_until: None,
    };
    let text = summarize(&half_open);
    assert!(
        !text.contains("force-close"),
        "a self-recovering half-open breaker must not instruct a manual force-close: {text}"
    );
    assert!(
        text.contains("probe"),
        "the summary should say a probe is admitted: {text}"
    );

    // The forced-open shape keeps its manual-recovery instruction.
    let forced = BlockedOn::ActivityCircuitOpen {
        activity_name: "charge_card".to_string(),
        phase: BlockingCircuitPhase::Open,
        forced_open: true,
        cooldown_until: None,
    };
    assert!(summarize(&forced).contains("force-close"));
}

/// `health()` must agree with the phase the verdict carries and with the
/// summary it renders.
///
/// `ExecutionHealth::Healthy` is documented as "progressing, **or blocked on
/// something that clears without intervention**". A half-open breaker is
/// exactly that: a probe is admissible now, and success closes it. A
/// `stalled` verdict ("needs a human: nothing will move this run forward
/// on its own") contradicts that contract. It also contradicts this
/// verdict's own summary, which says no operator action is required.
///
/// Issue #1193: an OPEN breaker's two shapes diverge. A FORCED open
/// (`forced_open: true`) genuinely needs a human -- `stalled`. An
/// ORGANICALLY-TRIPPED open (`forced_open: false`) admits a recovery
/// probe on a timer with no human involved. But no dispatch runs until then.
/// In defer mode, the default since issue #1809, each one waits in `PENDING`.
/// In fail-fast mode each one fails non-retryably (issue #369's
/// `ActivityFailure::circuit_open`).
/// So it is neither a clean `healthy` nor a human-needed `stalled`: it is
/// `degraded`. The split is keyed on `forced_open`, NOT `cooldown_until`
/// (PR #1365). An organic trip with an unrepresentable cooldown also has
/// `cooldown_until: None`, so that field alone cannot discriminate.
#[test]
fn half_open_circuit_health_is_healthy_not_stalled() {
    let half_open = BlockedOn::ActivityCircuitOpen {
        activity_name: "charge_card".to_string(),
        phase: BlockingCircuitPhase::HalfOpen,
        forced_open: false,
        cooldown_until: None,
    };
    assert_eq!(
        half_open.health(),
        ExecutionHealth::Healthy,
        "a half-open breaker recovers without a human, so it is not a stall"
    );

    // Operator-forced: no probe is admitted on any timer, so this
    // genuinely needs a human (`force-close`).
    let forced_open = BlockedOn::ActivityCircuitOpen {
        activity_name: "charge_card".to_string(),
        phase: BlockingCircuitPhase::Open,
        forced_open: true,
        cooldown_until: None,
    };
    assert_eq!(forced_open.health(), ExecutionHealth::Stalled);

    // Organically tripped: self-heals on a timer, but runs no dispatch
    // until then -- neither `healthy` nor `stalled`.
    let organic_open = BlockedOn::ActivityCircuitOpen {
        activity_name: "charge_card".to_string(),
        phase: BlockingCircuitPhase::Open,
        forced_open: false,
        cooldown_until: Some(jiff::Timestamp::now()),
    };
    assert_eq!(organic_open.health(), ExecutionHealth::Degraded);

    // AC (issue #1193): an organic trip whose cooldown could not be
    // represented (see `circuit_cooldown_until` in `diagnose_core.rs`) is STILL
    // `degraded`, not `stalled`. `forced_open` decides it. It stays `false`
    // whether or not the display deadline could be constructed.
    let organic_open_unrepresentable_cooldown = BlockedOn::ActivityCircuitOpen {
        activity_name: "charge_card".to_string(),
        phase: BlockingCircuitPhase::Open,
        forced_open: false,
        cooldown_until: None,
    };
    assert_eq!(
        organic_open_unrepresentable_cooldown.health(),
        ExecutionHealth::Degraded,
        "an organic trip must stay degraded even when its cooldown deadline \
         could not be computed -- cooldown_until: None must not be conflated \
         with forced_open: true"
    );
}

/// AC (issue #1193): pin the timed-vs-forced split across all three
/// observable circuit phases in one place, as the definitive reference.
///
/// Includes the unrepresentable-cooldown regression case. An organic trip
/// whose cooldown could not be represented as a `DateTime`
/// (`cooldown_until: None`) must still resolve to `Degraded`. That
/// distinguishes it from the truly forced-open case, which shares the same
/// `cooldown_until: None` shape for the opposite reason.
#[test]
fn circuit_health_pins_the_timed_vs_forced_split_across_all_three_phases() {
    let cases = [
        (
            "operator-forced open has no cooldown and needs a human",
            BlockingCircuitPhase::Open,
            true, // forced_open
            None,
            ExecutionHealth::Stalled,
        ),
        (
            "organically-tripped open self-heals on the cooldown timer, \
             but fast-fails every dispatch until then",
            BlockingCircuitPhase::Open,
            false,
            Some(t(30)),
            ExecutionHealth::Degraded,
        ),
        (
            "organically-tripped open with an unrepresentable cooldown is \
             still degraded, not stalled (Codex round-1 P2)",
            BlockingCircuitPhase::Open,
            false,
            None,
            ExecutionHealth::Degraded,
        ),
        (
            "half-open admits a probe right now and closes on success",
            BlockingCircuitPhase::HalfOpen,
            false,
            None,
            ExecutionHealth::Healthy,
        ),
    ];
    for (why, phase, forced_open, cooldown_until, expected) in cases {
        let verdict = BlockedOn::ActivityCircuitOpen {
            activity_name: "charge_card".to_string(),
            phase,
            forced_open,
            cooldown_until,
        };
        assert_eq!(verdict.health(), expected, "{why}");
    }
}

/// The classifier preserves the observed phase, so the two shapes above are
/// distinguishable at all.
#[test]
fn classifier_preserves_the_observed_circuit_phase() {
    let facts = PendingActivityFacts {
        circuit_phase: Some(BlockingCircuitPhase::HalfOpen),
        circuit_cooldown_until: None,
        ..healthy_activity()
    };
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::ActivityCircuitOpen {
            activity_name: "send_email".to_string(),
            phase: BlockingCircuitPhase::HalfOpen,
            forced_open: false,
            cooldown_until: None,
        }
    );
}

fn inputs_with(activities: Vec<PendingActivityFacts>) -> DiagnosisInputs {
    DiagnosisInputs {
        activities,
        ..Default::default()
    }
}

#[test]
fn due_unimpeded_activity_is_healthy_in_progress() {
    assert_eq!(
        classify_pending_activity(&healthy_activity(), t(0)),
        BlockedOn::HealthyInProgress
    );
}

#[test]
fn running_activity_is_healthy_even_with_impediments() {
    // A task a LIVE worker already holds is progressing; claim-time
    // impediments are irrelevant to work that is already claimed.
    let mut facts = healthy_activity();
    facts.task_state = "RUNNING".to_string();
    facts.has_live_worker = true;
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.rate_limit_saturated = true;
    facts.concurrency_saturated = true;
    facts.queue_paused = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::HealthyInProgress
    );
}

#[test]
fn orphaned_running_activity_is_not_reported_healthy() {
    // A claimed row whose queue has no live poller is a poison-pill orphan
    // (issue #367). The reclaimer heals it within a poll interval EXCEPT
    // when the whole fleet for that queue is down. That is the flagship
    // `activity_no_worker` case. A healthy verdict there answers "fine"
    // forever for a run that can never move.
    let mut facts = healthy_activity();
    facts.task_state = "RUNNING".to_string();
    facts.has_live_worker = false;
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(verdict.kind(), "activity_no_worker");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

#[test]
fn claimed_activity_is_healthy_in_progress() {
    let mut facts = healthy_activity();
    facts.task_state = "CLAIMED".to_string();
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::HealthyInProgress
    );
}

/// AC3: the case issue #486's coarse `pending_activity` bucket cannot express.
#[test]
fn zero_live_workers_on_queue_is_activity_no_worker() {
    let mut facts = healthy_activity();
    facts.has_live_worker = false;
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(
        verdict,
        BlockedOn::ActivityNoWorker {
            queue: "email".to_string(),
            activity_name: Some("send_email".to_string()),
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

/// AC5 (first half): an open breaker carries `cooldown_until`.
///
/// Issue #1193: a `cooldown_until` present means the trip was organic and
/// self-heals on a timer. So the health is `degraded`, not `stalled`. It
/// fast-fails until then, but no human is needed.
#[test]
fn open_circuit_is_activity_circuit_open_with_cooldown() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_cooldown_until = Some(t(30));
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(
        verdict,
        BlockedOn::ActivityCircuitOpen {
            activity_name: "send_email".to_string(),
            cooldown_until: Some(t(30)),
            phase: BlockingCircuitPhase::Open,
            forced_open: false,
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::Degraded);
}

/// AC (issue #1193): take an organic trip whose cooldown elapses before
/// this row is even due. It is not "heading for a terminal failure".
/// `CircuitBreakerRegistry::on_dispatch` checks the elapsed cooldown at the
/// ACTUAL dispatch instant. So this row's own future attempt is admitted as
/// the probe (or dispatches normally once closed), not fast-failed. Falls through to
/// the ordinary retry/deferral verdict instead.
#[test]
fn organic_open_falls_through_to_retrying_when_cooldown_clears_before_due() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_forced_open = false;
    facts.circuit_cooldown_until = Some(t(30));
    facts.scheduled_at = t(45); // due AFTER the cooldown elapses
    facts.attempt = 3;
    facts.last_error = Some("gateway 503".to_string());

    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(
        verdict,
        BlockedOn::ActivityRetrying {
            activity_name: Some("send_email".to_string()),
            attempt: 3,
            last_error: Some("gateway 503".to_string()),
            next_attempt_at: Some(t(45)),
        },
        "must fall through to the ordinary retry verdict, not \
         activity_circuit_open: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);

    // Without failure evidence it is a clean deferral instead.
    facts.last_error = None;
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::ActivityDeferred {
            activity_name: Some("send_email".to_string()),
            next_attempt_at: t(45),
        }
    );
}

/// The boundary: `scheduled_at == cooldown_until` counts as "clears
/// before due". The cooldown has fully elapsed when this row is attempted.
/// That matches the `elapsed >= policy.cooldown` check of
/// `CircuitBreakerRegistry::on_dispatch`.
#[test]
fn organic_cooldown_clearing_exactly_at_the_due_instant_still_falls_through() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_forced_open = false;
    facts.circuit_cooldown_until = Some(t(30));
    facts.scheduled_at = t(30);
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_deferred",
        "scheduled_at == cooldown_until must still fall through"
    );
}

/// The converse of the cooldown-clears-before-due rule. When the row is due
/// WHILE the breaker is still certainly open (cooldown ahead of
/// `scheduled_at`), the fast-fail is real. `degraded` is then the correct,
/// unchanged verdict.
#[test]
fn organic_open_still_wins_when_cooldown_has_not_cleared_by_due_time() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_forced_open = false;
    facts.circuit_cooldown_until = Some(t(30));
    facts.scheduled_at = t(20); // due BEFORE the cooldown elapses
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(verdict.kind(), "activity_circuit_open", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Degraded);
}

/// Forced-open has no cooldown to compare against at all. So the
/// cooldown-clears-before-due exception can never apply to it. It stays
/// `stalled` however far in the future `scheduled_at` is.
#[test]
fn forced_open_circuit_wins_regardless_of_how_far_in_the_future_the_task_is() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_forced_open = true;
    facts.circuit_cooldown_until = None;
    facts.scheduled_at = t(999_999);
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(verdict.kind(), "activity_circuit_open", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

/// AC (issue #1193): comparing only `scheduled_at` against `cooldown_until`
/// never applies the cooldown-clears-before-due rule to a row that is
/// ALREADY due. A read-only breaker snapshot deliberately keeps reporting
/// `open` with a *past* `cooldown_until` until some dispatch actually admits
/// the probe. So an already-due row whose cooldown has already elapsed is
/// exactly as "probe-ready" as a not-yet-due one whose cooldown will clear
/// before it is due. The
/// comparison must use the effective dispatch instant
/// (`max(now, scheduled_at)`), which for an already-due row is `now`.
#[test]
fn organic_open_falls_through_when_already_due_and_cooldown_already_cleared() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_forced_open = false;
    facts.circuit_cooldown_until = Some(t(-5)); // elapsed before `now`
    facts.scheduled_at = t(-10); // already due (healthy_activity()'s default)
    facts.last_error = Some("gateway 503".to_string());

    let verdict = classify_pending_activity(&facts, t(0));
    assert_ne!(
        verdict.kind(),
        "activity_circuit_open",
        "an already-due row whose cooldown already cleared is probe-ready, \
         not fast-failing: {verdict:?}"
    );
    // Due, unimpeded otherwise, with no failure evidence blocking a claim:
    // genuinely progressing, exactly as it would with no breaker at all.
    assert_eq!(verdict, BlockedOn::HealthyInProgress, "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);
}

/// The converse: an already-due row whose organic cooldown has NOT yet
/// elapsed is still certainly fast-failing right now, so `degraded`
/// remains correct.
#[test]
fn organic_open_still_wins_when_already_due_but_cooldown_has_not_cleared() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_forced_open = false;
    facts.circuit_cooldown_until = Some(t(5)); // still ahead of `now`
    facts.scheduled_at = t(-10); // already due
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(verdict.kind(), "activity_circuit_open", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Degraded);
}

#[test]
fn half_open_circuit_is_also_activity_circuit_open() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::HalfOpen);
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::ActivityCircuitOpen {
            activity_name: "send_email".to_string(),
            cooldown_until: None,
            phase: BlockingCircuitPhase::HalfOpen,
            forced_open: false,
        }
    );
}

/// A `HalfOpen` breaker never carries `circuit_forced_open: true` in
/// practice, because a forced-open breaker's phase never leaves `Open`.
/// The classifier still does not trust that invariant. It forces
/// `forced_open: false` for `HalfOpen`, whatever the fact says.
#[test]
fn half_open_forced_open_fact_is_ignored_for_half_open_phase() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::HalfOpen);
    facts.circuit_forced_open = true; // should never happen upstream
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::ActivityCircuitOpen {
            activity_name: "send_email".to_string(),
            cooldown_until: None,
            phase: BlockingCircuitPhase::HalfOpen,
            forced_open: false,
        },
        "a half-open verdict must never report forced_open: true"
    );
}

/// Direct coverage of the shared predicate (issue #1371). It must agree
/// with `classify_pending_activity`'s own guard on every shape swept by
/// the organic-cooldown tests above, since both now share one
/// implementation.
#[test]
fn activity_circuit_currently_blocks_matches_each_shape() {
    // No breaker at all.
    let facts = healthy_activity();
    assert!(!activity_circuit_currently_blocks(&facts, t(0)));

    // Half-open: a probe is admissible now, so it always blocks.
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::HalfOpen);
    assert!(activity_circuit_currently_blocks(&facts, t(0)));

    // Organic open, cooldown already cleared by the effective dispatch
    // instant: the row's own next attempt is the recovery probe.
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_cooldown_until = Some(t(-5));
    assert!(!activity_circuit_currently_blocks(&facts, t(0)));

    // Organic open, cooldown still ahead: still fast-fails.
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_cooldown_until = Some(t(5));
    assert!(activity_circuit_currently_blocks(&facts, t(0)));

    // Organic open, unrepresentable cooldown: no evidence it clears.
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_cooldown_until = None;
    assert!(activity_circuit_currently_blocks(&facts, t(0)));

    // Forced open ignores a past cooldown entirely; only force-close
    // clears it.
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_forced_open = true;
    facts.circuit_cooldown_until = Some(t(-5));
    assert!(activity_circuit_currently_blocks(&facts, t(0)));
}

/// An operator-forced-open breaker admits no probe on any timer, so it
/// has no meaningful cooldown to advertise. Its `forced_open` flag is
/// authoritative (issue #1193): sourced from the registry directly, not
/// inferred from the absent cooldown.
#[test]
fn forced_open_circuit_reports_no_cooldown() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_cooldown_until = None;
    facts.circuit_forced_open = true;
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(
        verdict,
        BlockedOn::ActivityCircuitOpen {
            activity_name: "send_email".to_string(),
            cooldown_until: None,
            phase: BlockingCircuitPhase::Open,
            forced_open: true,
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

/// AC (issue #1193): take an ORGANIC trip whose cooldown could not be
/// represented, e.g. a policy cooldown outside jiff's range. By
/// `cooldown_until` alone it looks identical to a forced-open breaker. Both
/// are `None`. `circuit_forced_open: false` is what keeps it
/// `degraded` instead of being misreported as `stalled`.
#[test]
fn organic_open_with_unrepresentable_cooldown_is_still_degraded() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.circuit_cooldown_until = None;
    facts.circuit_forced_open = false;
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(
        verdict,
        BlockedOn::ActivityCircuitOpen {
            activity_name: "send_email".to_string(),
            cooldown_until: None,
            phase: BlockingCircuitPhase::Open,
            forced_open: false,
        }
    );
    assert_eq!(
        verdict.health(),
        ExecutionHealth::Degraded,
        "an organic trip must stay degraded even when cooldown_until is None"
    );
}

/// AC5 (second half): retry backoff carries `attempt`, `last_error` and
/// `next_attempt_at` (the task row's `scheduled_at`).
#[test]
fn future_scheduled_at_is_activity_retrying() {
    let mut facts = healthy_activity();
    facts.attempt = 3;
    facts.last_error = Some("connection refused".to_string());
    facts.scheduled_at = t(45);
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(
        verdict,
        BlockedOn::ActivityRetrying {
            activity_name: Some("send_email".to_string()),
            attempt: 3,
            last_error: Some("connection refused".to_string()),
            next_attempt_at: Some(t(45)),
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);
}

#[test]
fn saturated_rate_limit_is_activity_rate_limited() {
    let mut facts = healthy_activity();
    facts.rate_limit_key = Some("tenant:acme".to_string());
    facts.rate_limit_saturated = true;
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(
        verdict,
        BlockedOn::ActivityRateLimited {
            key: "tenant:acme".to_string(),
            activity_name: Some("send_email".to_string()),
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);
}

#[test]
fn saturated_concurrency_is_activity_concurrency_deferred() {
    let mut facts = healthy_activity();
    facts.concurrency_key = Some("tenant:acme".to_string());
    facts.concurrency_saturated = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::ActivityConcurrencyDeferred {
            key: "tenant:acme".to_string(),
            activity_name: Some("send_email".to_string()),
        }
    );
}

/// Without the pause check, a paused queue with live workers and no other
/// impediment reads "healthy". That answer is wrong during the exact
/// triage this endpoint exists for.
#[test]
fn paused_queue_is_activity_queue_paused() {
    let mut facts = healthy_activity();
    facts.queue_paused = true;
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(
        verdict,
        BlockedOn::ActivityQueuePaused {
            queue: "email".to_string(),
            activity_name: Some("send_email".to_string()),
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::BlockedExternal);
}

/// A task in retry backoff on a queue with no live poller will never run:
/// reporting "retrying" would promise a retry that cannot happen.
#[test]
fn no_worker_outranks_retry_backoff() {
    let mut facts = healthy_activity();
    facts.has_live_worker = false;
    facts.scheduled_at = t(45);
    facts.attempt = 2;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_no_worker"
    );
}

/// Issue #807: an operator paused the activity TYPE while its queue still
/// has an eligible active worker. The `paused_activities` anti-join of
/// `claim_task` rejects the row for as long as the pause stands. So
/// `healthy_in_progress` is wrong during exactly the triage this endpoint
/// exists for.
#[test]
fn paused_activity_type_is_activity_paused() {
    let mut facts = healthy_activity();
    facts.activity_paused = true;
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(
        verdict,
        BlockedOn::ActivityPaused {
            activity_name: "send_email".to_string(),
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::BlockedExternal);
}

/// A pause is keyed by activity name, so a row with no name can never be
/// held by one. Defensive: never fabricate a verdict from a fact whose
/// subject is missing.
#[test]
fn activity_paused_without_a_name_cannot_be_reported() {
    let mut facts = healthy_activity();
    facts.activity_name = None;
    facts.activity_paused = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::HealthyInProgress
    );
}

/// An activity pause is a claim-time gate; a row a live worker already
/// holds has passed it.
#[test]
fn held_row_ignores_an_activity_pause() {
    let mut facts = healthy_activity();
    facts.task_state = "RUNNING".to_string();
    facts.claimant_is_live = Some(true);
    facts.activity_paused = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::HealthyInProgress
    );
}

/// Both operator holds stand: the queue pause is the broader lever (lifting
/// the activity pause alone still leaves the row held), so it leads. No
/// information is lost -- `contributing_reason_codes` carries both.
#[test]
fn queue_paused_outranks_activity_paused() {
    let mut facts = healthy_activity();
    facts.queue_paused = true;
    facts.activity_paused = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_queue_paused"
    );
}

/// A deliberate operator hold outranks fleet state, exactly as
/// `queue_paused_outranks_no_worker` does: the pause is the thing to lift.
#[test]
fn activity_paused_outranks_no_worker() {
    let mut facts = healthy_activity();
    facts.activity_paused = true;
    facts.has_live_worker = false;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_paused"
    );
}

#[test]
fn queue_paused_outranks_no_worker() {
    let mut facts = healthy_activity();
    facts.queue_paused = true;
    facts.has_live_worker = false;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_queue_paused"
    );
}

#[test]
fn no_worker_outranks_circuit_open() {
    let mut facts = healthy_activity();
    facts.has_live_worker = false;
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_no_worker"
    );
}

#[test]
fn circuit_open_outranks_concurrency_and_rate_limit() {
    let mut facts = healthy_activity();
    facts.circuit_phase = Some(BlockingCircuitPhase::Open);
    facts.concurrency_key = Some("k".to_string());
    facts.concurrency_saturated = true;
    facts.rate_limit_key = Some("r".to_string());
    facts.rate_limit_saturated = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_circuit_open"
    );
}

#[test]
fn missing_rate_limit_bucket_is_a_stall_not_a_refilling_saturation() {
    // `claim_task`'s gate is `EXISTS(bucket WHERE tokens >= 1.0)`. A key
    // with NO bucket row at all fails that `EXISTS` forever. Nothing
    // refills a row that does not exist, so the task is permanently
    // unclaimable. An `activity_rate_limited` verdict would put a
    // permanent condition behind a `healthy` verdict whose summary
    // promises automatic refill.
    let mut facts = healthy_activity();
    facts.rate_limit_key = Some("r".to_string());
    facts.rate_limit_bucket_missing = true;
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(verdict.kind(), "activity_rate_limit_bucket_missing");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

#[test]
fn missing_rate_limit_bucket_outranks_a_saturated_one() {
    // Both flags set is the shape a caller produces when it cannot tell
    // them apart; the permanent condition is the actionable one.
    let mut facts = healthy_activity();
    facts.rate_limit_key = Some("r".to_string());
    facts.rate_limit_saturated = true;
    facts.rate_limit_bucket_missing = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_rate_limit_bucket_missing"
    );
}

#[test]
fn missing_rate_limit_bucket_outranks_retry_backoff_and_transient_gates() {
    // Same reasoning `activity_no_worker` uses to outrank retry backoff. A
    // backing-off task with no bucket row is never claimable when it
    // becomes due. So `activity_retrying` promises a retry that cannot
    // happen. It likewise outranks the self-healing concurrency and
    // rate-limit gates.
    let mut facts = healthy_activity();
    facts.rate_limit_key = Some("r".to_string());
    facts.rate_limit_bucket_missing = true;
    facts.scheduled_at = t(45);
    facts.last_error = Some("connection reset".to_string());
    facts.concurrency_key = Some("k".to_string());
    facts.concurrency_saturated = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_rate_limit_bucket_missing"
    );
}

#[test]
fn no_worker_still_outranks_a_missing_rate_limit_bucket() {
    // Both are permanent, but a pollerless queue is the broader failure:
    // fixing the bucket alone would still leave nothing to claim it.
    let mut facts = healthy_activity();
    facts.has_live_worker = false;
    facts.rate_limit_key = Some("r".to_string());
    facts.rate_limit_bucket_missing = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_no_worker"
    );
}

#[test]
fn missing_bucket_without_a_key_cannot_be_reported() {
    // The verdict names the key, so a row with no rate-limit key at all
    // can never produce it however the flag is set.
    let mut facts = healthy_activity();
    facts.rate_limit_key = None;
    facts.rate_limit_bucket_missing = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::HealthyInProgress
    );
}

#[test]
fn held_row_ignores_a_missing_rate_limit_bucket() {
    // Every rate-limit gate is a CLAIM-time gate; a row a live worker
    // already holds has passed it.
    let mut facts = healthy_activity();
    facts.task_state = "RUNNING".to_string();
    facts.claimant_is_live = Some(true);
    facts.rate_limit_key = Some("r".to_string());
    facts.rate_limit_bucket_missing = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)),
        BlockedOn::HealthyInProgress
    );
}

#[test]
fn concurrency_outranks_rate_limit() {
    let mut facts = healthy_activity();
    facts.concurrency_key = Some("k".to_string());
    facts.concurrency_saturated = true;
    facts.rate_limit_key = Some("r".to_string());
    facts.rate_limit_saturated = true;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_concurrency_deferred"
    );
}

#[test]
fn retry_backoff_outranks_rate_limit_for_a_not_yet_due_task() {
    // A not-yet-due task has not reached the claim gates. So a momentarily
    // empty bucket says nothing about it. A bucket verdict also drops the
    // retry facts the operator needs.
    let mut facts = healthy_activity();
    facts.rate_limit_key = Some("r".to_string());
    facts.rate_limit_saturated = true;
    facts.scheduled_at = t(45);
    facts.last_error = Some("connection reset".to_string());
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_retrying"
    );
}

#[test]
fn not_yet_due_task_without_failure_evidence_is_deferred_not_retrying() {
    // `queue::defer_rate_limited_task` pushes `scheduled_at` forward AND
    // decrements the claim-time attempt back down, recording no error —
    // "a rate-limit deferral is not an attempt". Reporting that as
    // `activity_retrying` would send an operator hunting a failure that
    // never happened, so the verdict turns on failure evidence, not timing.
    let mut facts = healthy_activity();
    facts.scheduled_at = t(45);
    facts.last_error = None;
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(verdict.kind(), "activity_deferred");
    assert!(
        matches!(
            &verdict,
            BlockedOn::ActivityDeferred { next_attempt_at, .. } if *next_attempt_at == t(45)
        ),
        "must carry the deferral deadline: {verdict:?}"
    );
    // A clean deferral self-heals, so it is not a stall.
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);
}

#[test]
fn not_yet_due_task_with_failure_evidence_is_retrying() {
    // The mirror control: a recorded error is durable proof an attempt
    // really did fail (`CleanContinuationChangeset` never clears it), so
    // the retry facts are reported.
    let mut facts = healthy_activity();
    facts.scheduled_at = t(45);
    facts.attempt = 3;
    facts.last_error = Some("upstream 503".to_string());
    let verdict = classify_pending_activity(&facts, t(0));
    assert_eq!(verdict.kind(), "activity_retrying");
    assert!(
        matches!(
            &verdict,
            BlockedOn::ActivityRetrying {
                attempt: 3,
                last_error: Some(err),
                next_attempt_at: Some(at),
                ..
            } if err == "upstream 503" && *at == t(45)
        ),
        "must carry attempt/last_error/next_attempt_at: {verdict:?}"
    );
}

#[test]
fn non_self_healing_gates_still_outrank_a_clean_deferral() {
    // A task deferred toward a queue nothing polls will never run at all,
    // so the no-worker verdict must still win over the deferral.
    let mut facts = healthy_activity();
    facts.scheduled_at = t(45);
    facts.last_error = None;
    facts.has_live_worker = false;
    assert_eq!(
        classify_pending_activity(&facts, t(0)).kind(),
        "activity_no_worker"
    );
}

#[test]
fn healthy_activity_alongside_an_overdue_timer_is_not_a_stall() {
    // REGRESSION PIN. Moving the overdue-timer check above the activity
    // bucket looks like a fix ("an overdue timer is a lost-task wedge").
    // But it gives a false positive for a shape the engine produces
    // routinely. `join!(cancellable_timer.await_fire(), ctx.execute_activity(..))`
    // routes to `persist_scheduled_activities`. That parks the task on the
    // ACTIVITY and discards the armed deadline (`_min_fires_at`). The timer
    // then goes overdue as a matter of course while the activity runs, and
    // fires on the activity's completion wake — nothing is wrong. A false
    // "stalled" is the one verdict this endpoint must never emit, so the
    // activity verdict wins.
    let inputs = DiagnosisInputs {
        activities: vec![healthy_activity()],
        timers: vec![PendingTimerFacts {
            fires_at: t(-600), // ten minutes past due
        }],
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "healthy_in_progress",
        "an overdue timer alongside a healthy activity is not a stall: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);
}

#[test]
fn overdue_timer_still_wins_when_no_activity_is_pending() {
    // The complement: with no activity parking the task, the task WAS
    // rescheduled to the deadline. So an unfired timer past it proves the
    // wake never happened. It must outrank the healthy-looking waits, as
    // in a signal-or-deadline race whose deadline the engine missed.
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "timer_overdue", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

#[test]
fn wedged_activity_alongside_an_overdue_timer_reports_the_activity() {
    // When the activity IS the problem, its verdict is the actionable root
    // cause and the overdue timer is downstream of it.
    let mut facts = healthy_activity();
    facts.has_live_worker = false;
    let inputs = DiagnosisInputs {
        activities: vec![facts],
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "activity_no_worker", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

// ── A nondeterminism block is an engine-declared stall (PR #1188) ──
// Issue #603 keeps an nd-blocked execution `RUNNING`. It re-pends its
// workflow task `PENDING` at a backoff `scheduled_at`, indefinitely, until a
// compatible build is deployed. By row shape alone, that looks like an
// ordinary dispatcher deferral. Without the recorded `nd_blocked_at`
// fact, the endpoint reports a permanently wedged run as
// `healthy_in_progress`.

#[test]
fn nd_blocked_execution_is_not_reported_healthy() {
    // Exactly the #603 shape: RUNNING, task PENDING at the backoff instant,
    // a live poller, and no side-table work.
    let inputs = DiagnosisInputs {
        nd_block: Some(NdBlockFacts {
            blocked_at: t(-3600),
            reason: Some("expected ActivityScheduled(charge), got TimerStarted".to_string()),
            block_count: 12,
        }),
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(120),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict,
        BlockedOn::NonDeterminismBlocked {
            since: t(-3600),
            reason: Some("expected ActivityScheduled(charge), got TimerStarted".to_string()),
            block_count: 12,
        },
        "a replay-blocked run is a stall, not dispatch latency: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

#[test]
fn nd_block_outranks_every_side_table_cause() {
    // The block re-fires on EVERY decision cycle, so it wedges the run
    // regardless of what the side tables are doing. The activity's own
    // impediments still reach the operator via `contributing_reason_codes`.
    let inputs = DiagnosisInputs {
        nd_block: Some(NdBlockFacts {
            blocked_at: t(-600),
            reason: None,
            block_count: 1,
        }),
        activities: vec![healthy_activity()],
        timers: vec![PendingTimerFacts { fires_at: t(3600) }],
        children: vec![PendingChildFacts {
            child_exec_id: "child-1".to_string(),
            child_state: "RUNNING".to_string(),
        }],
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "non_determinism_blocked", "{verdict:?}");
}

#[test]
fn operator_pause_outranks_a_nondeterminism_block() {
    // Mirrors the engine: `block_workflow_for_non_determinism` observes a
    // pause under the row lock and re-parks instead of blocking. So a
    // pause is the operative fact when both are recorded.
    let inputs = DiagnosisInputs {
        is_paused: true,
        pause_actor: Some("oncall".to_string()),
        paused_since: Some(t(-60)),
        nd_block: Some(NdBlockFacts {
            blocked_at: t(-600),
            reason: None,
            block_count: 3,
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "paused", "{verdict:?}");
}

#[test]
fn terminal_outranks_a_nondeterminism_block() {
    let inputs = DiagnosisInputs {
        is_terminal: true,
        nd_block: Some(NdBlockFacts {
            blocked_at: t(-600),
            reason: None,
            block_count: 3,
        }),
        ..Default::default()
    };
    assert_eq!(classify_execution(&inputs, t(0)), None);
}

#[test]
fn no_nd_block_leaves_the_ladder_untouched() {
    // The default (`None`) must give the same verdict as a ladder with no
    // nondeterminism-block rung.
    let inputs = DiagnosisInputs {
        activities: vec![healthy_activity()],
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "healthy_in_progress", "{verdict:?}");
}

// ── A timer cannot fire if its own workflow task can never be claimed ──
// (PR #1188). A durable timer fires only when a worker claims the owning
// workflow task. So a hard impediment on THAT task outranks every timer
// verdict below. That is an operator queue pause (#619) or no live poller.
// Its *ordinary* healthy-dispatch result must NOT move up, though.
// Otherwise it masks the more specific `sleeping_timer`.

#[test]
fn sleeping_timer_on_a_paused_workflow_queue_reports_queue_paused() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(3600) }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(3600),
            queue_paused: true,
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "workflow_queue_paused",
        "a held queue means nothing will claim the task that fires this timer: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::BlockedExternal);
}

#[test]
fn sleeping_timer_on_a_dead_workflow_queue_reports_no_worker() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(3600) }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(3600),
            has_live_worker: false,
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "workflow_no_worker",
        "a timer whose owning task nobody polls will never fire: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

#[test]
fn sleeping_timer_with_a_healthy_workflow_queue_is_still_a_sleeping_timer() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(3600) }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(3600),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "sleeping_timer",
        "the ordinary healthy-dispatch result must not mask the timer: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);
}

#[test]
fn overdue_timer_on_a_dead_workflow_queue_reports_no_worker() {
    // Both are `stalled`, but `workflow_no_worker` names the queue an
    // operator must fix; `timer_overdue` only says a deadline elapsed.
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(-600),
            has_live_worker: false,
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "workflow_no_worker",
        "the hard impediment is the actionable cause, not the elapsed deadline: {verdict:?}"
    );
}

#[test]
fn claimed_workflow_task_on_a_dead_queue_outranks_a_sleeping_timer() {
    // A stale claim left by a crashed worker (issue #367) is an orphan, and
    // no timer it owns will ever fire.
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(3600) }],
        workflow_task: Some(WorkflowTaskFacts {
            state: "RUNNING".to_string(),
            has_worker: true,
            has_live_worker: false,
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "workflow_no_worker", "{verdict:?}");
}

#[test]
fn parked_workflow_task_never_masks_a_sleeping_timer() {
    // A parked row advances on a *wake*, not a claim, so no claim-time gate
    // applies to it and the side-table cause stays the answer.
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(3600) }],
        workflow_task: Some(WorkflowTaskFacts {
            has_live_worker: false,
            queue_paused: true,
            ..parked_wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "sleeping_timer", "{verdict:?}");
}

#[test]
fn wedged_activity_still_outranks_a_workflow_queue_impediment() {
    // The activity verdict names the specific thing an operator must fix.
    // So the workflow-task hard impediment is checked BELOW the activity
    // bucket, not above it.
    let inputs = DiagnosisInputs {
        activities: vec![PendingActivityFacts {
            has_live_worker: false,
            ..healthy_activity()
        }],
        timers: vec![PendingTimerFacts { fires_at: t(3600) }],
        workflow_task: Some(WorkflowTaskFacts {
            has_live_worker: false,
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "activity_no_worker", "{verdict:?}");
}

/// AC (issue #1193): the one exception to
/// `wedged_activity_still_outranks_a_workflow_queue_impediment` above.
/// A `Degraded` activity verdict promises "no human needed". But the run's
/// own workflow task can be unclaimable. Then the decision cycle itself is
/// frozen. Even activities that DO complete never become follow-up work.
/// That must win over the milder, already-doomed activity cause.
#[test]
fn degraded_organic_circuit_yields_to_a_frozen_workflow_task_no_worker() {
    let inputs = DiagnosisInputs {
        activities: vec![PendingActivityFacts {
            circuit_phase: Some(BlockingCircuitPhase::Open),
            circuit_cooldown_until: Some(t(30)),
            circuit_forced_open: false,
            ..healthy_activity()
        }],
        workflow_task: Some(WorkflowTaskFacts {
            has_live_worker: false,
            ..wf_task()
        }),
        ..Default::default()
    };
    // The activity alone would be `degraded` (organic circuit open).
    assert_eq!(
        classify_pending_activity(&inputs.activities[0], t(0)).health(),
        ExecutionHealth::Degraded
    );
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "workflow_no_worker",
        "a frozen decision cycle must win over a self-healing-but-doomed \
         activity: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

/// The other `workflow_task_hard_impediment` shape: an operator-paused
/// workflow queue. Same override, different remedy (`blocked_external`,
/// resume the queue, not a code fix).
#[test]
fn degraded_organic_circuit_yields_to_a_paused_workflow_queue() {
    let inputs = DiagnosisInputs {
        activities: vec![PendingActivityFacts {
            circuit_phase: Some(BlockingCircuitPhase::Open),
            circuit_cooldown_until: Some(t(30)),
            circuit_forced_open: false,
            ..healthy_activity()
        }],
        workflow_task: Some(WorkflowTaskFacts {
            queue_paused: true,
            has_live_worker: false,
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "workflow_queue_paused", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::BlockedExternal);
}

/// The override is scoped to `Degraded` only. A forced-open (`Stalled`)
/// activity verdict keeps winning over a frozen workflow task. That is the
/// guarantee `wedged_activity_still_outranks_a_workflow_queue_impediment`
/// pins. This test adds the circuit-specific case.
#[test]
fn forced_open_circuit_still_outranks_a_frozen_workflow_task() {
    let inputs = DiagnosisInputs {
        activities: vec![PendingActivityFacts {
            circuit_phase: Some(BlockingCircuitPhase::Open),
            circuit_cooldown_until: None,
            circuit_forced_open: true,
            ..healthy_activity()
        }],
        workflow_task: Some(WorkflowTaskFacts {
            has_live_worker: false,
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "activity_circuit_open",
        "a Stalled activity verdict is unaffected by this override: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

#[test]
fn workflow_task_hard_impediment_truth_table() {
    // Claimed + live poller: executing, no claim-time gate applies.
    assert!(
        workflow_task_hard_impediment(&WorkflowTaskFacts {
            state: "RUNNING".to_string(),
            has_worker: true,
            queue_paused: true,
            ..wf_task()
        })
        .is_none()
    );
    // Claimed + dead queue: an orphaned claim.
    assert_eq!(
        workflow_task_hard_impediment(&WorkflowTaskFacts {
            state: "RUNNING".to_string(),
            has_worker: true,
            has_live_worker: false,
            ..wf_task()
        })
        .map(|v| v.kind()),
        Some("workflow_no_worker")
    );
    // Parked: advances on a wake, so no claim-time gate applies.
    assert!(
        workflow_task_hard_impediment(&WorkflowTaskFacts {
            queue_paused: true,
            has_live_worker: false,
            ..parked_wf_task()
        })
        .is_none()
    );
    // PENDING: a pause outranks missing coverage.
    assert_eq!(
        workflow_task_hard_impediment(&WorkflowTaskFacts {
            queue_paused: true,
            has_live_worker: false,
            ..wf_task()
        })
        .map(|v| v.kind()),
        Some("workflow_queue_paused")
    );
    assert_eq!(
        workflow_task_hard_impediment(&WorkflowTaskFacts {
            has_live_worker: false,
            ..wf_task()
        })
        .map(|v| v.kind()),
        Some("workflow_no_worker")
    );
    // PENDING, covered and unheld: no HARD impediment (the ordinary
    // dispatch verdict is deliberately not returned here).
    assert!(workflow_task_hard_impediment(&wf_task()).is_none());
}

// ── Overdue timers must own the workflow wake (PR #1188) ──

/// The external-handoff counterexample from the issue #809 review.
/// `persist_scheduled_external_activity` parks the workflow task and
/// discards the armed deadline. So a cancellable timer awaited alongside
/// an external activity goes overdue while the callback is outstanding.
/// Unlike the activity case, the handoff ranks BELOW the overdue check.
/// So the ordering cannot protect it — the check itself must.
#[test]
fn overdue_timer_with_a_parked_task_reports_the_external_handoff() {
    let inputs = DiagnosisInputs {
        external_handoffs: vec![ExternalHandoffFacts {
            token: "cb-token".to_string(),
            activity_name: Some("call_partner".to_string()),
        }],
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        workflow_task: Some(parked_wf_task()),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "awaiting_external_handoff",
        "a parked task means the callback owns the wake, not the timer: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::BlockedExternal);
}

/// The same defect for `persist_all_started_child_workflows`, which parks
/// and discards the deadline identically.
#[test]
fn overdue_timer_with_a_parked_task_reports_the_pending_child() {
    let inputs = DiagnosisInputs {
        children: vec![PendingChildFacts {
            child_exec_id: "child-1".to_string(),
            child_state: "RUNNING".to_string(),
        }],
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        workflow_task: Some(parked_wf_task()),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "pending_child", "{verdict:?}");
}

/// And for `persist_signal_wait_park`: a PURE `wait_for_signal` parks
/// without rescheduling, so an unrelated armed timer going overdue beside
/// it is expected, not a missed wake.
#[test]
fn overdue_timer_with_a_parked_task_reports_the_awaited_signal() {
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        workflow_task: Some(parked_wf_task()),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "awaiting_signal", "{verdict:?}");
}

/// The complement that must NOT regress. A `receive_signal_timeout`
/// deadline race (issue #476) routes to `persist_started_timer`. That
/// calls `reschedule_task(task_id, fires_at)`, so the task IS due to wake
/// at the deadline. An unfired timer past it, with the task still PENDING and
/// unclaimed, proves the wake never happened. It must still outrank the
/// healthy-looking `awaiting_signal` beneath it.
#[test]
fn overdue_timer_wins_when_the_workflow_wake_was_genuinely_missed() {
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        workflow_task: Some(WorkflowTaskFacts {
            // reschedule_task set scheduled_at = fires_at, and nothing
            // claimed it.
            scheduled_at: t(-600),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "timer_overdue", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

/// Issue #1191. `wake_workflow_task` re-pends a PARKED row to PENDING
/// with `scheduled_at` set to the wake instant, not to any timer's
/// deadline. That row shape is identical to `persist_started_timer`'s:
/// PENDING, unclaimed, `scheduled_at` in the past. Under saturated
/// workflow dispatch slots, the row ages past the grace window before a
/// worker claims it. So `workflow_wake_was_missed` alone reports a
/// missed wake. But this run was already woken by a signal, child, or
/// handoff completion, not by the timer. The timer's `fires_at` must
/// not match `scheduled_at`, so the verdict must not be `timer_overdue`.
#[test]
fn overdue_timer_suppressed_when_a_different_wake_source_re_pended_the_task() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            // Armed long before the wake, unrelated to it.
            fires_at: t(-1_200),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            // The wake instant, not the timer's deadline. Aged past the
            // grace window by saturated dispatch slots.
            scheduled_at: t(-90),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    // Nothing else is pending, so the run falls to the plain
    // sleeping-timer bucket. That is healthy, and correctly so: the timer
    // fires whenever the task is next claimed.
    assert_eq!(
        verdict.kind(),
        "sleeping_timer",
        "the timer did not own this wake, so it must not be reported as the stall: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy, "{verdict:?}");
}

/// Wiring-level pin: `classify_execution` must use the real
/// `TIMER_OWNERSHIP_TOLERANCE_SECONDS` constant, not some looser
/// threshold, and must accept a match exactly at its boundary.
#[test]
fn overdue_timer_correlates_at_exactly_the_tolerance_boundary() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            fires_at: t(-600 - TIMER_OWNERSHIP_TOLERANCE_SECONDS),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(-600),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "timer_overdue", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled, "{verdict:?}");
}

/// The complement: one second past the tolerance, wired end to end, not
/// only in [`timer_owns_the_wake_truth_table`]'s isolated check.
#[test]
fn overdue_timer_does_not_correlate_one_second_past_the_tolerance() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            fires_at: t(-600 - TIMER_OWNERSHIP_TOLERANCE_SECONDS - 1),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(-600),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_ne!(verdict.kind(), "timer_overdue", "{verdict:?}");
}

/// Two armed timers: an EARLIER one that does not own the wake, and a
/// LATER one that does. `classify_execution` must filter by ownership
/// before picking the earliest overdue candidate. Otherwise the earlier,
/// non-owning timer would win by `min_by_key(fires_at)` alone, and
/// reintroduce the issue #1191 false positive.
#[test]
fn overdue_timer_correlation_wins_over_an_earlier_non_owning_timer() {
    let inputs = DiagnosisInputs {
        timers: vec![
            // Earlier, and overdue, but unrelated to this wake.
            PendingTimerFacts {
                fires_at: t(-1_200),
            },
            // Later, but the one that actually owns the wake.
            PendingTimerFacts { fires_at: t(-600) },
        ],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(-600),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    match verdict {
        BlockedOn::TimerOverdue { fires_at, .. } => {
            assert_eq!(
                fires_at,
                t(-600),
                "must report the OWNING timer: {fires_at:?}"
            );
        }
        other => panic!("expected timer_overdue naming the owning timer, got {other:?}"),
    }
}

/// `timer_owns_the_wake`'s timestamp proximity ALONE can be
/// coincidentally satisfied by an unrelated armed timer landing near
/// the wake instant. That reintroduces the issue #1191 false positive
/// in a narrower window. `wake_source_repended_this_row`'s
/// `created_at` fingerprint must veto it even when the coincidence
/// lands.
#[test]
fn overdue_timer_does_not_correlate_via_coincidental_proximity_alone() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            // Within `timer_owns_the_wake`'s tolerance of scheduled_at
            // below, purely by coincidence -- an unrelated, separately
            // armed timer, not the one that woke this run.
            fires_at: t(-99),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            // `wake_workflow_task`'s re-pend: scheduled_at = wake
            // instant - 5s, created_at = the wake instant itself.
            scheduled_at: t(-98),
            created_at: Some(t(-93)),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "sleeping_timer",
        "created_at proves a different wake source re-pended this row: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy, "{verdict:?}");
}

/// Issue #1191 review. A wake-source re-pend can be delayed well
/// past `WAKE_REPEND_SKEW_SECONDS` by database or network saturation
/// between the Rust bind and the server executing the `UPDATE`. It
/// must still be recognized, even while an unrelated armed timer
/// coincidentally sits within `timer_owns_the_wake`'s tolerance of
/// `scheduled_at`.
#[test]
fn overdue_timer_does_not_correlate_when_the_wake_repend_was_delayed() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            // Still within `timer_owns_the_wake`'s tolerance of
            // scheduled_at below, by coincidence.
            fires_at: t(-99),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(-98),
            // A 20-second bind-to-execute delay under saturation:
            // `created_at` lands well past the ordinary ~5-second
            // gap, but the check has no upper bound to exceed.
            created_at: Some(t(-98 + 20)),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "sleeping_timer",
        "a delayed wake re-pend must still be recognized: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy, "{verdict:?}");
}

/// Issue #1191 review. `release_suspended_workflow_claim_query`
/// (issue #1182) is a SECOND production path that resets a workflow
/// task row for redispatch. Its fingerprint differs:
/// `scheduled_at = NOW()`, no backdating at all, so the gap is ~0,
/// not ~5. It must be recognized too, even while an unrelated armed
/// timer coincidentally sits within `timer_owns_the_wake`'s
/// tolerance of that near-zero `scheduled_at`.
#[test]
fn overdue_timer_does_not_correlate_after_a_suspended_claim_release() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            // Within `timer_owns_the_wake`'s tolerance of scheduled_at
            // below, purely by coincidence.
            fires_at: t(-99),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            // `release_suspended_workflow_claim_query`'s re-pend:
            // scheduled_at = NOW(), created_at = clock_timestamp(),
            // both from the same statement -- gap ~0.
            scheduled_at: t(-98),
            created_at: Some(t(-98)),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "sleeping_timer",
        "a claim-release re-pend must be recognized too: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy, "{verdict:?}");
}

/// Issue #1191 review. A genuinely SHORT timer's own
/// `created_at`-to-`scheduled_at` gap can land inside
/// `wake_source_repended_this_row`'s small negative slack. That is
/// because `created_at` (the row's original creation) sat only
/// moments before the timer's own near-immediate deadline. An EXACT
/// `scheduled_at == fires_at` match must still win regardless.
/// `queue::reschedule_task` produces that exact match for any timer
/// duration, short or long.
#[test]
fn overdue_timer_wins_for_a_genuinely_short_timer_despite_a_small_created_at_gap() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(-65) }],
        workflow_task: Some(WorkflowTaskFacts {
            // A 1-second timer: created_at sits 1 second before its
            // own deadline, inside the small negative slack.
            scheduled_at: t(-65),
            created_at: Some(t(-66)),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "timer_overdue", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled, "{verdict:?}");
}

/// Issue #1402. A queue-pause resume credits held time back onto
/// `scheduled_at` (`queue_pause::resume_shift_scheduled_at_query`).
/// That can drift it an UNBOUNDED distance from the timer's own
/// `fires_at` — long past both the exact match and
/// `timer_owns_the_wake`'s tolerance. Neither discriminator fires.
/// Without the preserved marker this falls through to a healthy
/// `sleeping_timer`, masking a genuinely missed wake. `timer_fires_at`
/// is untouched by that shift (the `UPDATE` never mentions it), so it
/// still proves this row is that timer's.
#[test]
fn overdue_timer_correlates_via_the_preserved_marker_after_a_resume_shift() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            fires_at: t(-3_600),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            // Paused for an hour past the timer's own deadline, then
            // resumed: scheduled_at credits the hour forward, landing
            // nowhere near fires_at or within any fixed tolerance.
            scheduled_at: t(-90),
            // Untouched by the resume shift -- the row's real, original
            // creation time, same as any other timer-owned row.
            created_at: Some(t(-7_200)),
            timer_fires_at: Some(t(-3_600)),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "timer_overdue", "{verdict:?}");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled, "{verdict:?}");
    match verdict {
        BlockedOn::TimerOverdue { fires_at, .. } => {
            assert_eq!(
                fires_at,
                t(-3_600),
                "must name the owning timer: {fires_at:?}"
            );
        }
        other => panic!("expected timer_overdue, got {other:?}"),
    }
}

/// The preserved marker is evidence, not proof on its own: it must
/// still defer to `wake_source_repended_this_row` (issue #1402). A
/// row whose wake reason genuinely changed (a signal, a child, or a
/// handoff resolved) always goes through a path that clears
/// `timer_fires_at` in production. That is PROVIDED the code doing
/// the repending knows about that column. It might not. During a
/// rolling deploy of this very column, an old-binary worker's repend
/// clears nothing it has never heard of (issue #1402 review). This pins
/// the classifier's own behavior for that case. It is indistinguishable
/// at read time from a future write-path bug that forgets to clear it.
/// Both must fail safe, not misattribute the row to a stale, unrelated
/// timer.
#[test]
fn overdue_timer_marker_is_vetoed_by_real_repend_evidence() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            fires_at: t(-3_600),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(-98),
            // `wake_workflow_task`'s repend fingerprint: created_at
            // lands ~5s after scheduled_at. An old-binary worker's
            // repend leaves this identical shape, whether or not its
            // binary version even knows `timer_fires_at` exists.
            created_at: Some(t(-98 + 5)),
            // A stale marker: either a hypothetical bug, or a
            // pre-upgrade binary that repended the row without
            // knowing to clear it.
            timer_fires_at: Some(t(-3_600)),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "sleeping_timer",
        "created_at proves a different wake source re-pended this row, \
         so a stale timer_fires_at must not override it: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy, "{verdict:?}");
}

/// Issue #1402 review. A near-zero-duration timer whose row later drifts
/// through one of the three marker-preserving paths. Modeled here after
/// `release_task_for_capability_miss_query`, a short backoff that
/// moves `scheduled_at` without touching `created_at` or
/// `timer_fires_at`. The row's own `created_at`-to-`fires_at` gap
/// already sits inside `wake_source_repended_this_row`'s small
/// negative slack, purely because the timer was so short-lived.
///
/// This IS a real false negative. A narrower fix was tried and
/// reverted (see this file's own history): exempting the marker from
/// the veto entirely fixes this case. But that reopens a WORSE one.
/// During a mixed-version rollout of this column, an old-binary
/// repend leaves an unaware marker uncleared. An unconditionally
/// trusted marker then reports a false `timer_overdue` on a row that
/// is not actually stalled at all. That failure is near-guaranteed on
/// every rolling deploy of this fix. This one needs a genuinely short
/// timer AND a same-reason drift small enough to still land inside
/// the slack. This pins the accepted, narrower failure mode: a false
/// `sleeping_timer`, not a false `timer_overdue`.
#[test]
fn overdue_timer_short_timer_marker_is_vetoed_by_a_small_capability_miss_style_drift() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            fires_at: t(-3_600),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            // A one-second capability-miss backoff nudged scheduled_at
            // past the timer's own deadline.
            scheduled_at: t(-3_599),
            // Untouched by that backoff -- a zero-duration timer's
            // own creation instant, identical to its deadline.
            created_at: Some(t(-3_600)),
            timer_fires_at: Some(t(-3_600)),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "sleeping_timer",
        "the accepted, narrower failure mode: a short timer's own gap read as a re-pend \
         rather than trusting the marker unconditionally: {verdict:?}"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy, "{verdict:?}");
}

/// A row with no marker at all keeps the pre-#1402 ladder
/// byte-identical. That covers a pre-#1402 legacy row, or one this
/// endpoint's own writes never armed a timer for.
/// `timer_owns_the_wake`'s tolerance is still what decides it.
#[test]
fn overdue_timer_without_a_marker_falls_back_to_timer_owns_the_wake() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            fires_at: t(-3_600),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(-90),
            created_at: Some(t(-7_200)),
            timer_fires_at: None,
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "sleeping_timer",
        "no marker and no timestamp proximity -- must not attribute the \
         overdue task to an unrelated timer: {verdict:?}"
    );
}

/// Issue #1402 review. Two overdue timers: an OLD, unrelated one that
/// happens to sort first by `fires_at`, and the row's genuine owner.
/// `classify_execution` picks `min_by_key(fires_at)` among every
/// candidate `is_the_missed_timer_wake` accepts. The marker match
/// must be the only thing that decides which timer is a candidate at
/// all. Otherwise the older, unrelated timer would win the tie-break
/// and report the wrong deadline.
#[test]
fn overdue_timer_marker_picks_the_owning_timer_not_the_earliest_one() {
    let inputs = DiagnosisInputs {
        timers: vec![
            // Unrelated, older, and NOT the marker match -- must be
            // rejected as a candidate entirely, not merely lose a tie.
            PendingTimerFacts {
                fires_at: t(-9_000),
            },
            PendingTimerFacts {
                fires_at: t(-3_600),
            },
        ],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(-90),
            created_at: Some(t(-10_800)),
            timer_fires_at: Some(t(-3_600)),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    match verdict {
        BlockedOn::TimerOverdue { fires_at, .. } => {
            assert_eq!(
                fires_at,
                t(-3_600),
                "must name the marker-matched timer, not the older \
                 unrelated one: {fires_at:?}"
            );
        }
        other => panic!("expected timer_overdue, got {other:?}"),
    }
}

/// Issue #1402 review. A stale `timer_fires_at` left on a PARKED row
/// is already safe by construction. `workflow_wake_was_missed` gates
/// on `state == "PENDING"` before `is_the_missed_timer_wake` ever
/// runs. So a parked row's own wait (a signal here) always wins. This
/// pins that behavior. A future reordering of the two checks must not
/// silently reintroduce the misattribution.
#[test]
fn overdue_timer_marker_on_a_parked_row_never_masks_its_own_wait() {
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        timers: vec![PendingTimerFacts {
            fires_at: t(-3_600),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            // A leftover marker a hypothetical bug failed to clear
            // when this row was parked on the signal below.
            timer_fires_at: Some(t(-3_600)),
            ..parked_wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(
        verdict.kind(),
        "awaiting_signal",
        "a parked row's own wait must win regardless of a stale \
         marker: {verdict:?}"
    );
}

/// Issue #1402 review. `wake_source_repended_this_row` answers `false`
/// (no evidence either way) for a pre-`#501` legacy row with no
/// `created_at`. It cannot veto a marker match there. That is safe,
/// not a hole. The marker itself is only ever set by
/// `queue::reschedule_task`, from the same value as `fires_at`. So a
/// `Some` marker is current, positive evidence on its own. This pins
/// that the ladder still resolves correctly without the veto's help.
#[test]
fn overdue_timer_marker_wins_without_a_created_at_veto_available() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            fires_at: t(-3_600),
        }],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(-90),
            created_at: None,
            timer_fires_at: Some(t(-3_600)),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "timer_overdue", "{verdict:?}");
}

#[test]
fn overdue_timer_suppressed_while_a_worker_holds_the_claim() {
    // A worker is on the decision cycle right now; it ingests due timers
    // when it claims. Nothing was missed.
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        workflow_task: Some(WorkflowTaskFacts {
            state: "RUNNING".to_string(),
            has_worker: true,
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "awaiting_signal", "{verdict:?}");
}

#[test]
fn overdue_timer_suppressed_when_the_next_wake_is_still_ahead() {
    // Two armed timers: the earliest is overdue, but the task is scheduled
    // to wake at the LATER one, which will observe it. Not a missed wake.
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        timers: vec![
            PendingTimerFacts { fires_at: t(-600) },
            PendingTimerFacts { fires_at: t(900) },
        ],
        workflow_task: Some(WorkflowTaskFacts {
            scheduled_at: t(900),
            ..wf_task()
        }),
        ..Default::default()
    };
    let verdict =
        classify_execution(&inputs, t(0)).expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "awaiting_signal", "{verdict:?}");
}

#[test]
fn workflow_wake_was_missed_truth_table() {
    // No evidence supplied: keep the unconditional missed-wake verdict.
    assert!(workflow_wake_was_missed(None, t(0)));
    // Claimed right now.
    assert!(!workflow_wake_was_missed(
        Some(&WorkflowTaskFacts {
            state: "RUNNING".to_string(),
            has_worker: true,
            scheduled_at: t(-600),
            ..wf_task()
        }),
        t(0)
    ));
    // Parked: another wake source owns it.
    assert!(!workflow_wake_was_missed(Some(&parked_wf_task()), t(0)));
    // PENDING and overdue past the grace window: the wake was missed.
    assert!(workflow_wake_was_missed(
        Some(&WorkflowTaskFacts {
            scheduled_at: t(-TIMER_OVERDUE_GRACE_SECONDS),
            ..wf_task()
        }),
        t(0)
    ));
    // PENDING but only just due: ordinary dispatch latency.
    assert!(!workflow_wake_was_missed(
        Some(&WorkflowTaskFacts {
            scheduled_at: t(-TIMER_OVERDUE_GRACE_SECONDS + 1),
            ..wf_task()
        }),
        t(0)
    ));
    // PENDING with the wake still ahead.
    assert!(!workflow_wake_was_missed(
        Some(&WorkflowTaskFacts {
            scheduled_at: t(300),
            ..wf_task()
        }),
        t(0)
    ));
}

/// Issue #1191's new discriminator, in isolation from the ladder it feeds.
#[test]
fn timer_owns_the_wake_truth_table() {
    // Exact match: `queue::reschedule_task` sets scheduled_at = fires_at.
    assert!(timer_owns_the_wake(t(-600), t(-600)));
    // Within tolerance either side -- DB round-trip precision, not a
    // different wake source.
    assert!(timer_owns_the_wake(
        t(-600),
        t(-600 + TIMER_OWNERSHIP_TOLERANCE_SECONDS)
    ));
    assert!(timer_owns_the_wake(
        t(-600),
        t(-600 - TIMER_OWNERSHIP_TOLERANCE_SECONDS)
    ));
    // Just outside tolerance: a different wake source re-pended the task.
    assert!(!timer_owns_the_wake(
        t(-600),
        t(-600 + TIMER_OWNERSHIP_TOLERANCE_SECONDS + 1)
    ));
    // Wildly unrelated timestamps: the real-world shape of a signal,
    // child, or handoff wake beside an unrelated armed timer (#1191).
    assert!(!timer_owns_the_wake(t(-90), t(-1_200)));
}

/// Issue #1191, in isolation from the ladder it feeds.
#[test]
fn wake_source_repended_this_row_truth_table() {
    // `wake_workflow_task`'s fingerprint: created_at lands ~5s after
    // scheduled_at (the wake instant vs. its backdated scheduled_at).
    assert!(wake_source_repended_this_row(&WorkflowTaskFacts {
        scheduled_at: t(-98),
        created_at: Some(t(-98 + 5)),
        ..wf_task()
    }));
    // `release_suspended_workflow_claim_query`'s fingerprint: no
    // backdating at all, so the gap is ~0, not ~5. A different
    // production path, a different constant -- both must pass.
    assert!(wake_source_repended_this_row(&WorkflowTaskFacts {
        scheduled_at: t(-98),
        created_at: Some(t(-98)),
        ..wf_task()
    }));
    // A large gap, from a re-pend delayed well past its own
    // backdating constant under saturation (issue #1191 review).
    // This is the same saturated-dispatch condition this whole
    // diagnosis exists to classify correctly.
    assert!(wake_source_repended_this_row(&WorkflowTaskFacts {
        scheduled_at: t(-98),
        created_at: Some(t(-98 + 60)),
        ..wf_task()
    }));
    // At the negative floor: ordinary clock skew between the Rust
    // host and the Postgres server.
    assert!(wake_source_repended_this_row(&WorkflowTaskFacts {
        scheduled_at: t(-98),
        created_at: Some(t(-98 + WAKE_REPEND_MIN_GAP_SECONDS)),
        ..wf_task()
    }));
    // Just past the negative floor.
    assert!(!wake_source_repended_this_row(&WorkflowTaskFacts {
        scheduled_at: t(-98),
        created_at: Some(t(-98 + WAKE_REPEND_MIN_GAP_SECONDS - 1)),
        ..wf_task()
    }));
    // A genuine timer-owned reschedule: created_at is untouched, far
    // OLDER than scheduled_at -- `wf_task()`'s own ordinary shape.
    assert!(!wake_source_repended_this_row(&wf_task()));
    // A pre-`#501` legacy row: no `created_at` at all. No evidence
    // either way, so this reports `false` -- never a false positive.
    assert!(!wake_source_repended_this_row(&WorkflowTaskFacts {
        scheduled_at: t(-98),
        created_at: None,
        ..wf_task()
    }));
}

#[test]
fn retrying_outranks_a_clean_deferral_across_rows() {
    // Cross-task worst-of: recorded failure evidence is the more
    // actionable of the two, so it wins the fold.
    let mut deferred = healthy_activity();
    deferred.scheduled_at = t(45);
    let mut retrying = healthy_activity();
    retrying.scheduled_at = t(45);
    retrying.last_error = Some("boom".to_string());
    let verdict = classify_execution(&inputs_with(vec![deferred, retrying]), t(0))
        .expect("non-terminal execution must yield a verdict");
    assert_eq!(verdict.kind(), "activity_retrying");
}

#[test]
fn activity_precedence_ladder_is_strictly_ordered() {
    let ranks = [
        BlockedOn::ActivityQueuePaused {
            queue: "q".into(),
            activity_name: None,
        },
        BlockedOn::ActivityNoWorker {
            queue: "q".into(),
            activity_name: None,
        },
        // Issue #1193: the three circuit-open shapes are ranked by health
        // severity (forced > organic > half-open), so no two
        // differently-healthed shapes ever share a tier.
        BlockedOn::ActivityCircuitOpen {
            activity_name: "a".into(),
            cooldown_until: None,
            phase: BlockingCircuitPhase::Open,
            forced_open: true,
        },
        BlockedOn::ActivityCircuitOpen {
            activity_name: "a".into(),
            cooldown_until: Some(t(30)),
            phase: BlockingCircuitPhase::Open,
            forced_open: false,
        },
        BlockedOn::ActivityCircuitOpen {
            activity_name: "a".into(),
            cooldown_until: None,
            phase: BlockingCircuitPhase::HalfOpen,
            forced_open: false,
        },
        BlockedOn::ActivityConcurrencyDeferred {
            key: "k".into(),
            activity_name: None,
        },
        BlockedOn::ActivityRateLimited {
            key: "r".into(),
            activity_name: None,
        },
        BlockedOn::ActivityRetrying {
            activity_name: Some("a".into()),
            attempt: 1,
            last_error: None,
            next_attempt_at: None,
        },
        BlockedOn::HealthyInProgress,
    ];
    for pair in ranks.windows(2) {
        assert!(
            activity_precedence(&pair[0]) > activity_precedence(&pair[1]),
            "{} must outrank {}",
            pair[0].kind(),
            pair[1].kind()
        );
    }
}

#[test]
fn terminal_execution_has_no_blocked_on() {
    let inputs = DiagnosisInputs {
        is_terminal: true,
        ..Default::default()
    };
    assert_eq!(classify_execution(&inputs, t(0)), None);
}

/// A terminal execution reports terminal even if stale rows linger.
#[test]
fn terminal_outranks_every_pending_row() {
    let inputs = DiagnosisInputs {
        is_terminal: true,
        activities: vec![healthy_activity()],
        children: vec![PendingChildFacts {
            child_exec_id: "c".into(),
            child_state: "RUNNING".into(),
        }],
        ..Default::default()
    };
    assert_eq!(classify_execution(&inputs, t(0)), None);
}

#[test]
fn paused_execution_outranks_pending_activity() {
    let inputs = DiagnosisInputs {
        is_paused: true,
        pause_actor: Some("oncall".to_string()),
        paused_since: Some(t(-600)),
        activities: vec![healthy_activity()],
        ..Default::default()
    };
    let verdict = classify_execution(&inputs, t(0)).expect("non-terminal");
    assert_eq!(
        verdict,
        BlockedOn::Paused {
            actor: Some("oncall".to_string()),
            since: Some(t(-600)),
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::BlockedExternal);
}

/// AC6: a RUNNING execution with no pending work of any kind.
#[test]
fn no_pending_work_is_stalled() {
    let verdict = classify_execution(&DiagnosisInputs::default(), t(0)).expect("non-terminal");
    assert_eq!(verdict, BlockedOn::NoPendingWork);
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

/// AC4: a long sleep is not a stall, however old the last event is.
#[test]
fn future_timer_is_sleeping_timer_and_healthy() {
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts {
            fires_at: t(86_400),
        }],
        ..Default::default()
    };
    let verdict = classify_execution(&inputs, t(0)).expect("non-terminal");
    assert_eq!(
        verdict,
        BlockedOn::SleepingTimer {
            fires_at: t(86_400)
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);
}

/// When several timers are open the earliest deadline is the one that
/// governs when the run wakes.
#[test]
fn earliest_timer_wins() {
    let inputs = DiagnosisInputs {
        timers: vec![
            PendingTimerFacts { fires_at: t(900) },
            PendingTimerFacts { fires_at: t(60) },
        ],
        ..Default::default()
    };
    assert_eq!(
        classify_execution(&inputs, t(0)),
        Some(BlockedOn::SleepingTimer { fires_at: t(60) })
    );
}

#[test]
fn awaited_signal_is_blocked_external() {
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: Some(t(-3600)),
        }],
        ..Default::default()
    };
    let verdict = classify_execution(&inputs, t(0)).expect("non-terminal");
    assert_eq!(
        verdict,
        BlockedOn::AwaitingSignal {
            signal_name: "approval".to_string(),
            since: Some(t(-3600)),
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::BlockedExternal);
}

#[test]
fn pending_child_is_healthy() {
    let inputs = DiagnosisInputs {
        children: vec![PendingChildFacts {
            child_exec_id: "child-1".to_string(),
            child_state: "RUNNING".to_string(),
        }],
        ..Default::default()
    };
    let verdict = classify_execution(&inputs, t(0)).expect("non-terminal");
    assert_eq!(
        verdict,
        BlockedOn::PendingChild {
            child_exec_id: "child-1".to_string(),
            child_state: "RUNNING".to_string(),
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);
}

#[test]
fn external_handoff_is_blocked_external() {
    let inputs = DiagnosisInputs {
        external_handoffs: vec![ExternalHandoffFacts {
            token: "tok-1".to_string(),
            activity_name: Some("await_carrier".to_string()),
        }],
        ..Default::default()
    };
    let verdict = classify_execution(&inputs, t(0)).expect("non-terminal");
    assert_eq!(
        verdict,
        BlockedOn::AwaitingExternalHandoff {
            token: "tok-1".to_string(),
            activity_name: Some("await_carrier".to_string()),
        }
    );
    assert_eq!(verdict.health(), ExecutionHealth::BlockedExternal);
}

/// Category ladder mirrors issue #486's own `StallReason` ordering, so the
/// two surfaces agree about which category wins.
#[test]
fn category_ladder_activity_then_handoff_then_child_then_signal_then_timer() {
    let full = DiagnosisInputs {
        activities: vec![healthy_activity()],
        external_handoffs: vec![ExternalHandoffFacts {
            token: "tok".into(),
            activity_name: None,
        }],
        children: vec![PendingChildFacts {
            child_exec_id: "c".into(),
            child_state: "RUNNING".into(),
        }],
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "s".into(),
            since: None,
        }],
        timers: vec![PendingTimerFacts { fires_at: t(60) }],
        ..Default::default()
    };
    assert_eq!(
        classify_execution(&full, t(0)).map(|b| b.kind()),
        Some("healthy_in_progress")
    );

    let mut no_activity = full;
    no_activity.activities.clear();
    assert_eq!(
        classify_execution(&no_activity, t(0)).map(|b| b.kind()),
        Some("awaiting_external_handoff")
    );

    let mut no_handoff = no_activity.clone();
    no_handoff.external_handoffs.clear();
    assert_eq!(
        classify_execution(&no_handoff, t(0)).map(|b| b.kind()),
        Some("pending_child")
    );

    let mut no_child = no_handoff.clone();
    no_child.children.clear();
    assert_eq!(
        classify_execution(&no_child, t(0)).map(|b| b.kind()),
        Some("awaiting_signal")
    );

    let mut only_timer = no_child.clone();
    only_timer.awaited_signals.clear();
    assert_eq!(
        classify_execution(&only_timer, t(0)).map(|b| b.kind()),
        Some("sleeping_timer")
    );
}

/// A fan-out with nineteen healthy slots and one wedged slot must report the
/// wedged one, not "healthy".
#[test]
fn worst_activity_wins_across_a_fan_out() {
    let mut activities: Vec<PendingActivityFacts> = (0..19).map(|_| healthy_activity()).collect();
    let mut stuck = healthy_activity();
    stuck.queue = "reports".to_string();
    stuck.has_live_worker = false;
    activities.push(stuck);
    let verdict = classify_execution(&inputs_with(activities), t(0)).expect("non-terminal");
    assert_eq!(
        verdict,
        BlockedOn::ActivityNoWorker {
            queue: "reports".to_string(),
            activity_name: Some("send_email".to_string()),
        }
    );
}

/// AC (issue #1193): a forced-open breaker elsewhere in
/// the same fan-out must never be masked by an organically-tripped one.
/// Before the precedence split, both mapped to the SAME health
/// (`Stalled`), so a tie here did not matter. Now they diverge (`Stalled`
/// vs `Degraded`). The old flat `ActivityCircuitOpen => 5` precedence let
/// the keep-the-first-max fold of `classify_execution` pick the first row.
/// That hid an actionable stall behind a self-healing one. Pinned in BOTH
/// row orders, so the fix is not an artifact of list order.
#[test]
fn forced_open_circuit_outranks_an_organic_one_in_the_same_fan_out() {
    let mut organic = healthy_activity();
    organic.activity_name = Some("organic_activity".to_string());
    organic.circuit_phase = Some(BlockingCircuitPhase::Open);
    organic.circuit_cooldown_until = Some(t(30));
    organic.circuit_forced_open = false;

    let mut forced = healthy_activity();
    forced.activity_name = Some("forced_activity".to_string());
    forced.circuit_phase = Some(BlockingCircuitPhase::Open);
    forced.circuit_cooldown_until = None;
    forced.circuit_forced_open = true;

    let organic_first =
        classify_execution(&inputs_with(vec![organic.clone(), forced.clone()]), t(0))
            .expect("non-terminal");
    assert_eq!(
        organic_first,
        BlockedOn::ActivityCircuitOpen {
            activity_name: "forced_activity".to_string(),
            phase: BlockingCircuitPhase::Open,
            forced_open: true,
            cooldown_until: None,
        },
        "the forced-open row must win even when the organic row is listed first"
    );
    assert_eq!(organic_first.health(), ExecutionHealth::Stalled);

    let forced_first =
        classify_execution(&inputs_with(vec![forced, organic]), t(0)).expect("non-terminal");
    assert_eq!(
        forced_first,
        BlockedOn::ActivityCircuitOpen {
            activity_name: "forced_activity".to_string(),
            phase: BlockingCircuitPhase::Open,
            forced_open: true,
            cooldown_until: None,
        },
        "and must win when listed first too -- the ladder decides, not row order"
    );
    assert_eq!(forced_first.health(), ExecutionHealth::Stalled);
}

/// AC (issue #1193): the same masking risk, one tier
/// down. An organically-tripped breaker elsewhere in the same fan-out
/// must never be masked by a half-open one. Before this fix, both shared
/// precedence 5. A half-open row ordered first won the fold and reported
/// the execution `healthy`. Meanwhile a DIFFERENT activity's organic trip
/// headed toward a terminal, non-retryable failure. Pinned in BOTH row
/// orders.
#[test]
fn organic_circuit_outranks_a_half_open_one_in_the_same_fan_out() {
    let mut half_open = healthy_activity();
    half_open.activity_name = Some("half_open_activity".to_string());
    half_open.circuit_phase = Some(BlockingCircuitPhase::HalfOpen);
    half_open.circuit_cooldown_until = None;
    half_open.circuit_forced_open = false;

    let mut organic = healthy_activity();
    organic.activity_name = Some("organic_activity".to_string());
    organic.circuit_phase = Some(BlockingCircuitPhase::Open);
    organic.circuit_cooldown_until = Some(t(30));
    organic.circuit_forced_open = false;

    let half_open_first =
        classify_execution(&inputs_with(vec![half_open.clone(), organic.clone()]), t(0))
            .expect("non-terminal");
    assert_eq!(
        half_open_first,
        BlockedOn::ActivityCircuitOpen {
            activity_name: "organic_activity".to_string(),
            phase: BlockingCircuitPhase::Open,
            forced_open: false,
            cooldown_until: Some(t(30)),
        },
        "the organic-open row must win even when the half-open row is listed first"
    );
    assert_eq!(half_open_first.health(), ExecutionHealth::Degraded);

    let organic_first =
        classify_execution(&inputs_with(vec![organic, half_open]), t(0)).expect("non-terminal");
    assert_eq!(
        organic_first,
        BlockedOn::ActivityCircuitOpen {
            activity_name: "organic_activity".to_string(),
            phase: BlockingCircuitPhase::Open,
            forced_open: false,
            cooldown_until: Some(t(30)),
        },
        "and must win when listed first too -- the ladder decides, not row order"
    );
    assert_eq!(organic_first.health(), ExecutionHealth::Degraded);
}

#[test]
fn all_healthy_activities_report_healthy_in_progress() {
    let activities: Vec<PendingActivityFacts> = (0..5).map(|_| healthy_activity()).collect();
    assert_eq!(
        classify_execution(&inputs_with(activities), t(0)),
        Some(BlockedOn::HealthyInProgress)
    );
}

/// Deterministic across repeated calls and input permutations of equal rank:
/// the same fact set always yields the same verdict.
#[test]
fn worst_of_selection_is_deterministic_for_equal_ranks() {
    let mut a = healthy_activity();
    a.queue = "alpha".to_string();
    a.has_live_worker = false;
    let mut b = healthy_activity();
    b.queue = "beta".to_string();
    b.has_live_worker = false;
    let first = classify_execution(&inputs_with(vec![a.clone(), b.clone()]), t(0));
    for _ in 0..5 {
        assert_eq!(
            classify_execution(&inputs_with(vec![a.clone(), b.clone()]), t(0)),
            first
        );
    }
    // Equal rank: the first row in the caller's (deterministically ordered)
    // list wins.
    assert_eq!(
        first,
        Some(BlockedOn::ActivityNoWorker {
            queue: "alpha".to_string(),
            activity_name: Some("send_email".to_string()),
        })
    );
}

#[test]
fn blocked_on_serializes_internally_tagged_snake_case() {
    let json = serde_json::to_value(BlockedOn::ActivityNoWorker {
        queue: "email".to_string(),
        activity_name: None,
    })
    .unwrap();
    assert_eq!(json["type"], "activity_no_worker");
    assert_eq!(json["queue"], "email");
    assert!(
        json.get("activity_name").is_none(),
        "absent optional fields are omitted, not null"
    );
}

#[test]
fn unit_variants_serialize_as_tagged_objects() {
    assert_eq!(
        serde_json::to_value(BlockedOn::NoPendingWork).unwrap(),
        serde_json::json!({"type": "no_pending_work"})
    );
    assert_eq!(
        serde_json::to_value(BlockedOn::HealthyInProgress).unwrap(),
        serde_json::json!({"type": "healthy_in_progress"})
    );
}

#[test]
fn blocked_on_round_trips_through_json() {
    let cases = vec![
        BlockedOn::HealthyInProgress,
        BlockedOn::NoPendingWork,
        BlockedOn::AwaitingSignal {
            signal_name: "s".into(),
            since: Some(t(1)),
        },
        BlockedOn::SleepingTimer { fires_at: t(2) },
        BlockedOn::PendingChild {
            child_exec_id: "c".into(),
            child_state: "RUNNING".into(),
        },
        BlockedOn::ActivityRetrying {
            activity_name: Some("a".into()),
            attempt: 2,
            last_error: Some("boom".into()),
            next_attempt_at: Some(t(3)),
        },
        BlockedOn::ActivityNoWorker {
            queue: "q".into(),
            activity_name: Some("a".into()),
        },
        BlockedOn::ActivityCircuitOpen {
            activity_name: "a".into(),
            cooldown_until: Some(t(4)),
            phase: BlockingCircuitPhase::Open,
            forced_open: false,
        },
        BlockedOn::ActivityRateLimited {
            key: "k".into(),
            activity_name: None,
        },
        BlockedOn::ActivityConcurrencyDeferred {
            key: "k".into(),
            activity_name: None,
        },
        BlockedOn::ActivityQueuePaused {
            queue: "q".into(),
            activity_name: None,
        },
        BlockedOn::AwaitingExternalHandoff {
            token: "t".into(),
            activity_name: None,
        },
        BlockedOn::Paused {
            actor: Some("op".into()),
            since: Some(t(5)),
        },
    ];
    for case in cases {
        let json = serde_json::to_string(&case).unwrap();
        let back: BlockedOn = serde_json::from_str(&json).unwrap();
        assert_eq!(back, case, "round trip failed for {json}");
    }
}

#[test]
fn kind_matches_the_serialized_discriminator() {
    let cases = vec![
        BlockedOn::HealthyInProgress,
        BlockedOn::NoPendingWork,
        BlockedOn::SleepingTimer { fires_at: t(1) },
        BlockedOn::Paused {
            actor: None,
            since: None,
        },
        BlockedOn::ActivityNoWorker {
            queue: "q".into(),
            activity_name: None,
        },
    ];
    for case in cases {
        let json = serde_json::to_value(&case).unwrap();
        assert_eq!(json["type"], case.kind());
    }
}

#[test]
fn execution_health_wire_strings_are_stable() {
    assert_eq!(ExecutionHealth::Healthy.as_str(), "healthy");
    assert_eq!(ExecutionHealth::Stalled.as_str(), "stalled");
    assert_eq!(
        ExecutionHealth::BlockedExternal.as_str(),
        "blocked_external"
    );
    assert_eq!(ExecutionHealth::Terminal.as_str(), "terminal");
    assert_eq!(ExecutionHealth::Degraded.as_str(), "degraded");
    for health in [
        ExecutionHealth::Healthy,
        ExecutionHealth::Stalled,
        ExecutionHealth::BlockedExternal,
        ExecutionHealth::Terminal,
        ExecutionHealth::Degraded,
    ] {
        assert_eq!(serde_json::to_value(health).unwrap(), health.as_str());
    }
}

/// AC (issue #1193): an organically-tripped open breaker's summary must
/// state the automatic-recovery deadline, not imply human action. It must
/// also name the non-retryable fast-fail interaction (issue #369). So an
/// operator reading `degraded` never mistakes it for a clean wait. A
/// forced-open breaker's summary keeps naming `force-close` as the
/// remedy and must not claim an automatic deadline.
#[test]
fn organic_open_summary_states_deadline_and_fast_fail_not_force_close() {
    let until = t(30);
    let organic = BlockedOn::ActivityCircuitOpen {
        activity_name: "charge_card".to_string(),
        phase: BlockingCircuitPhase::Open,
        forced_open: false,
        cooldown_until: Some(until),
    };
    let summary = summarize(&organic);
    assert!(
        !summary.contains("force-close"),
        "an organically-tripped breaker self-heals; it must not tell an \
         operator to force-close it: {summary}"
    );
    assert!(
        summary.contains(&crate::time::utc_display(until)),
        "the summary must state the automatic-recovery deadline: {summary}"
    );
    assert!(
        summary.contains("fast-fail") || summary.contains("non-retryable"),
        "the summary must name the non-retryable fast-fail interaction \
         (issue #369) so a `degraded` verdict is never mistaken for a \
         clean wait: {summary}"
    );

    // AC (issue #1193): organic + unrepresentable
    // cooldown must still read like the organic case above (deadline
    // language, no force-close), not like the forced case below.
    let organic_unrepresentable = BlockedOn::ActivityCircuitOpen {
        activity_name: "charge_card".to_string(),
        phase: BlockingCircuitPhase::Open,
        forced_open: false,
        cooldown_until: None,
    };
    let organic_unrepresentable_summary = summarize(&organic_unrepresentable);
    assert!(
        !organic_unrepresentable_summary.contains("force-close"),
        "forced_open: false must never read as operator-forced, even with \
         no cooldown_until: {organic_unrepresentable_summary}"
    );
    assert!(
        organic_unrepresentable_summary.contains("fast-fail")
            || organic_unrepresentable_summary.contains("non-retryable"),
        "must still name the fast-fail interaction: {organic_unrepresentable_summary}"
    );

    let forced = BlockedOn::ActivityCircuitOpen {
        activity_name: "charge_card".to_string(),
        phase: BlockingCircuitPhase::Open,
        forced_open: true,
        cooldown_until: None,
    };
    let forced_summary = summarize(&forced);
    assert!(
        forced_summary.contains("force-close"),
        "a forced-open breaker genuinely needs a human: {forced_summary}"
    );
}

#[test]
fn summary_names_the_actionable_root_cause() {
    let summary = summarize(&BlockedOn::ActivityNoWorker {
        queue: "email".to_string(),
        activity_name: Some("send_email".to_string()),
    });
    assert!(summary.contains("email"), "{summary}");
    assert!(
        summary.contains("no live worker"),
        "the summary must name the root cause in words: {summary}"
    );
}

#[test]
fn every_variant_has_a_non_empty_summary() {
    let cases = vec![
        BlockedOn::HealthyInProgress,
        BlockedOn::NoPendingWork,
        BlockedOn::AwaitingSignal {
            signal_name: "s".into(),
            since: None,
        },
        BlockedOn::SleepingTimer { fires_at: t(2) },
        BlockedOn::PendingChild {
            child_exec_id: "c".into(),
            child_state: "RUNNING".into(),
        },
        BlockedOn::ActivityRetrying {
            activity_name: Some("a".into()),
            attempt: 2,
            last_error: None,
            next_attempt_at: None,
        },
        BlockedOn::ActivityNoWorker {
            queue: "q".into(),
            activity_name: None,
        },
        BlockedOn::ActivityCircuitOpen {
            activity_name: "a".into(),
            cooldown_until: None,
            phase: BlockingCircuitPhase::Open,
            forced_open: true,
        },
        // Issue #1193: the organic-open (`cooldown_until: Some(_)`) shape
        // has its own summary branch, distinct from the forced-open one
        // above. Exercise it here too. The dedicated summary-text test is
        // then not the only non-emptiness proof.
        BlockedOn::ActivityCircuitOpen {
            activity_name: "a".into(),
            cooldown_until: Some(t(30)),
            phase: BlockingCircuitPhase::Open,
            forced_open: false,
        },
        BlockedOn::ActivityRateLimited {
            key: "k".into(),
            activity_name: None,
        },
        BlockedOn::ActivityConcurrencyDeferred {
            key: "k".into(),
            activity_name: None,
        },
        BlockedOn::ActivityQueuePaused {
            queue: "q".into(),
            activity_name: None,
        },
        BlockedOn::AwaitingExternalHandoff {
            token: "t".into(),
            activity_name: None,
        },
        BlockedOn::Paused {
            actor: None,
            since: None,
        },
    ];
    for case in cases {
        let summary = summarize(&case);
        assert!(
            !summary.trim().is_empty(),
            "empty summary for {}",
            case.kind()
        );
    }
}

#[test]
fn overdue_unfired_timer_is_stalled_not_healthy() {
    // A durable timer fires ONLY when a worker claims the owning workflow
    // task (`worker::ingest_due_timers_and_signals`); there is no separate
    // timer scanner. So an unfired timer past its deadline means the
    // workflow task was never claimed. That is the exact lost-task stall
    // this endpoint exists to surface. A `sleeping_timer` (healthy)
    // verdict lets a timer DOWNGRADE the `no_pending_work` stall that the
    // same wedge reports without one.
    let now = t(0);
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        ..DiagnosisInputs::default()
    };
    let verdict = classify_execution(&inputs, now).expect("running execution has a verdict");
    assert_eq!(
        verdict.kind(),
        "timer_overdue",
        "an unfired timer past its deadline is a stall, not a healthy sleep"
    );
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
    match verdict {
        BlockedOn::TimerOverdue {
            fires_at,
            overdue_by_seconds,
        } => {
            assert_eq!(fires_at, t(-600));
            assert_eq!(overdue_by_seconds, 600);
        }
        other => panic!("expected TimerOverdue, got {other:?}"),
    }
}

#[test]
fn future_timer_is_still_healthy_however_old_the_run_is() {
    // The AC4 guarantee must survive the overdue fix: a deadline still in
    // the future is a healthy sleep regardless of event age.
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(8_000) }],
        ..DiagnosisInputs::default()
    };
    let verdict = classify_execution(&inputs, t(0)).expect("running execution");
    assert_eq!(verdict.kind(), "sleeping_timer");
    assert_eq!(verdict.health(), ExecutionHealth::Healthy);
}

#[test]
fn a_just_due_timer_is_still_healthy_inside_the_grace_window() {
    // A deadline that passed moments ago is ordinary scheduling latency —
    // the next worker poll will fire it. Only a deadline missed across many
    // poll cycles is a wedge.
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(0) }],
        ..DiagnosisInputs::default()
    };
    assert_eq!(
        classify_execution(&inputs, t(0)).expect("running").kind(),
        "sleeping_timer"
    );
    // One second inside the window: still healthy.
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(0) }],
        ..DiagnosisInputs::default()
    };
    assert_eq!(
        classify_execution(&inputs, t(TIMER_OVERDUE_GRACE_SECONDS - 1))
            .expect("running")
            .kind(),
        "sleeping_timer"
    );
    // Exactly at the window: a wedge.
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(0) }],
        ..DiagnosisInputs::default()
    };
    assert_eq!(
        classify_execution(&inputs, t(TIMER_OVERDUE_GRACE_SECONDS))
            .expect("running")
            .kind(),
        "timer_overdue"
    );
}

#[test]
fn an_overdue_timer_is_not_masked_by_an_awaited_signal() {
    // The signal-or-deadline race (issue #476) parks on BOTH a signal and a
    // durable deadline. If the engine missed that deadline, reporting the
    // healthy-looking `awaiting_signal` would hide the wedge behind a
    // legitimate-looking external wait.
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        timers: vec![PendingTimerFacts { fires_at: t(-600) }],
        ..DiagnosisInputs::default()
    };
    let verdict = classify_execution(&inputs, t(0)).expect("running");
    assert_eq!(verdict.kind(), "timer_overdue");
    assert_eq!(verdict.health(), ExecutionHealth::Stalled);
}

#[test]
fn a_future_deadline_still_yields_to_an_awaited_signal() {
    // The converse: a deadline still ahead is a healthy race, and the signal
    // is the more informative answer.
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        timers: vec![PendingTimerFacts { fires_at: t(8_000) }],
        ..DiagnosisInputs::default()
    };
    assert_eq!(
        classify_execution(&inputs, t(0)).expect("running").kind(),
        "awaiting_signal"
    );
}

#[test]
fn earliest_timer_governs_the_overdue_verdict() {
    // The earliest deadline is the one that should already have woken the
    // run, so it — not a later healthy one — decides the verdict.
    let inputs = DiagnosisInputs {
        timers: vec![
            PendingTimerFacts { fires_at: t(8_000) },
            PendingTimerFacts { fires_at: t(-800) },
        ],
        ..DiagnosisInputs::default()
    };
    let verdict = classify_execution(&inputs, t(0)).expect("running execution");
    match verdict {
        BlockedOn::TimerOverdue { fires_at, .. } => assert_eq!(fires_at, t(-800)),
        other => panic!("expected TimerOverdue, got {other:?}"),
    }
}

#[test]
fn backoff_outranks_self_healing_gates_so_retry_facts_survive() {
    // A task that is not yet due has not reached the claim gates at all, so
    // a momentarily-empty bucket says nothing about it. Reporting
    // `activity_rate_limited` would drop `attempt`, `last_error` and
    // `next_attempt_at` — precisely the three fields an operator wants.
    let now = t(0);
    let mut facts = healthy_activity();
    facts.scheduled_at = t(600);
    facts.attempt = 4;
    facts.last_error = Some("connection reset".to_string());
    facts.rate_limit_saturated = true;
    facts.rate_limit_key = Some("tenant-a".to_string());
    facts.concurrency_saturated = true;
    facts.concurrency_key = Some("tenant-a".to_string());

    match classify_pending_activity(&facts, now) {
        BlockedOn::ActivityRetrying {
            attempt,
            last_error,
            next_attempt_at,
            ..
        } => {
            assert_eq!(attempt, 4);
            assert_eq!(last_error.as_deref(), Some("connection reset"));
            assert_eq!(next_attempt_at, Some(t(600)));
        }
        other => panic!("a not-yet-due task must report its retry facts, got {other:?}"),
    }
}

#[test]
fn a_due_task_still_reports_the_live_rate_limit_gate() {
    // The converse of the test above: once the task IS due, the claim gate
    // is the honest answer.
    let now = t(0);
    let mut facts = healthy_activity();
    facts.scheduled_at = t(-100);
    facts.rate_limit_saturated = true;
    facts.rate_limit_key = Some("tenant-a".to_string());
    assert_eq!(
        classify_pending_activity(&facts, now).kind(),
        "activity_rate_limited"
    );
}

#[test]
fn non_self_healing_gates_still_outrank_backoff() {
    // A backing-off task on a pollerless queue will never run, so promising
    // a retry would be a lie. These three stay above backoff.
    let now = t(0);
    let mut base = healthy_activity();
    base.scheduled_at = t(600);

    let mut no_worker = base.clone();
    no_worker.has_live_worker = false;
    assert_eq!(
        classify_pending_activity(&no_worker, now).kind(),
        "activity_no_worker"
    );

    let mut paused = base.clone();
    paused.queue_paused = true;
    assert_eq!(
        classify_pending_activity(&paused, now).kind(),
        "activity_queue_paused"
    );

    let mut breaker = base;
    breaker.circuit_phase = Some(BlockingCircuitPhase::Open);
    assert_eq!(
        classify_pending_activity(&breaker, now).kind(),
        "activity_circuit_open"
    );
}

#[test]
fn unnamed_activity_in_backoff_is_not_reported_healthy() {
    // `harvest_task_queue.activity_name` is nullable. A nameless row that is
    // provably not due must not fall through to "nothing is blocking this".
    let now = t(0);
    let mut facts = healthy_activity();
    facts.activity_name = None;
    facts.scheduled_at = t(600);

    // Without failure evidence the row is a clean dispatcher deferral.
    match classify_pending_activity(&facts, now) {
        BlockedOn::ActivityDeferred {
            activity_name,
            next_attempt_at,
        } => {
            assert!(activity_name.is_none());
            assert_eq!(next_attempt_at, t(600));
        }
        other => panic!("expected a nameless deferral verdict, got {other:?}"),
    }

    // With failure evidence it is a genuine retry backoff — still nameless,
    // still never "nothing is blocking this".
    facts.last_error = Some("boom".to_string());
    match classify_pending_activity(&facts, now) {
        BlockedOn::ActivityRetrying {
            activity_name,
            next_attempt_at,
            ..
        } => {
            assert!(activity_name.is_none());
            assert_eq!(next_attempt_at, Some(t(600)));
        }
        other => panic!("expected a nameless retry verdict, got {other:?}"),
    }
}

// ── The run's own workflow task row (issue #809, PR #1188 review) ──────

/// A PENDING, due, unimpeded workflow task on a covered queue.
///
/// `created_at` is fixed well before every `scheduled_at` this suite's
/// call sites override it to. So `wake_source_repended_this_row` never
/// fires by accident for a fixture not testing it (issue #1191).
fn wf_task() -> WorkflowTaskFacts {
    WorkflowTaskFacts {
        state: "PENDING".to_string(),
        claimant_is_live: None,
        has_worker: false,
        queue_name: "default".to_string(),
        scheduled_at: t(-10),
        created_at: Some(t(-3_600)),
        queue_paused: false,
        has_live_worker: true,
        timer_fires_at: None,
    }
}

/// A *parked* workflow task: `RUNNING` with a NULL worker. Produced by
/// every `*_park` persist path, none of which reschedules the task to an
/// armed timer's deadline.
fn parked_wf_task() -> WorkflowTaskFacts {
    WorkflowTaskFacts {
        state: "RUNNING".to_string(),
        has_worker: false,
        ..wf_task()
    }
}

fn inputs_with_wf_task(task: WorkflowTaskFacts) -> DiagnosisInputs {
    DiagnosisInputs {
        workflow_task: Some(task),
        ..Default::default()
    }
}

#[test]
fn claimed_workflow_task_is_healthy_not_a_lost_task() {
    // The decision cycle is executing on a worker right now. A long local
    // activity (issue #98) holds this shape for up to a minute, and it
    // schedules no queue row of any kind.
    let task = WorkflowTaskFacts {
        state: "RUNNING".to_string(),
        has_worker: true,
        ..wf_task()
    };
    assert_eq!(
        classify_workflow_task(&task),
        Some(BlockedOn::HealthyInProgress)
    );
    let verdict = classify_execution(&inputs_with_wf_task(task), t(0));
    assert_eq!(verdict, Some(BlockedOn::HealthyInProgress));
    assert_eq!(
        verdict.map(|v| v.health()),
        Some(ExecutionHealth::Healthy),
        "an executing decision cycle must never read as stalled",
    );
}

#[test]
fn pending_workflow_task_on_a_dead_queue_reports_no_worker() {
    let task = WorkflowTaskFacts {
        has_live_worker: false,
        ..wf_task()
    };
    let verdict = classify_execution(&inputs_with_wf_task(task), t(0));
    match verdict {
        Some(BlockedOn::WorkflowNoWorker { ref queue }) => assert_eq!(queue, "default"),
        other => panic!("expected workflow_no_worker, got {other:?}"),
    }
    assert_eq!(verdict.map(|v| v.health()), Some(ExecutionHealth::Stalled));
}

#[test]
fn pending_workflow_task_on_a_paused_queue_reports_queue_paused() {
    // A paused queue outranks the dead-queue check: the operator's hold is
    // the actionable cause even when no worker happens to be polling.
    let task = WorkflowTaskFacts {
        queue_paused: true,
        has_live_worker: false,
        ..wf_task()
    };
    let verdict = classify_execution(&inputs_with_wf_task(task), t(0));
    match verdict {
        Some(BlockedOn::WorkflowQueuePaused { ref queue }) => assert_eq!(queue, "default"),
        other => panic!("expected workflow_queue_paused, got {other:?}"),
    }
    assert_eq!(
        verdict.map(|v| v.health()),
        Some(ExecutionHealth::BlockedExternal)
    );
}

#[test]
fn pending_workflow_task_with_a_live_worker_is_dispatch_latency_not_a_stall() {
    assert_eq!(
        classify_execution(&inputs_with_wf_task(wf_task()), t(0)),
        Some(BlockedOn::HealthyInProgress)
    );
}

#[test]
fn not_yet_due_pending_workflow_task_with_a_live_worker_is_healthy() {
    // Deliberately deferred by the dispatcher (retry backoff, a rate-limit
    // or capability-miss redelivery). With a live poller on the queue this
    // genuinely self-heals when `scheduled_at` arrives.
    let task = WorkflowTaskFacts {
        scheduled_at: t(30),
        ..wf_task()
    };
    assert_eq!(
        classify_workflow_task(&task),
        Some(BlockedOn::HealthyInProgress)
    );
}

#[test]
fn not_yet_due_pending_workflow_task_on_a_dead_queue_reports_no_worker() {
    // A deferral only self-heals if something will claim the row when the
    // timestamp arrives. With no poller on the queue, nothing ever will.
    // So the coverage gap is the operative fact and must outrank the
    // deferral. `classify_pending_activity` uses the same hard-impediment
    // order.
    let task = WorkflowTaskFacts {
        scheduled_at: t(30),
        has_live_worker: false,
        ..wf_task()
    };
    let verdict = classify_execution(&inputs_with_wf_task(task), t(0));
    match verdict {
        Some(BlockedOn::WorkflowNoWorker { ref queue }) => assert_eq!(queue, "default"),
        other => {
            panic!("expected workflow_no_worker for a deferral nobody will claim, got {other:?}")
        }
    }
    assert_eq!(verdict.map(|v| v.health()), Some(ExecutionHealth::Stalled));
}

#[test]
fn claimed_workflow_task_on_a_dead_queue_is_an_orphan_not_healthy() {
    // A crashed worker leaves its workflow task RUNNING with a non-null
    // worker_id until the poison-pill reclaimer processes it (issue #367).
    // If nothing polls the queue, that stale claim never advances. Then
    // "the handler is executing right now" answers "fine" forever for a
    // run that cannot move.
    let task = WorkflowTaskFacts {
        state: "RUNNING".to_string(),
        has_worker: true,
        has_live_worker: false,
        ..wf_task()
    };
    let verdict = classify_execution(&inputs_with_wf_task(task), t(0));
    match verdict {
        Some(BlockedOn::WorkflowNoWorker { ref queue }) => assert_eq!(queue, "default"),
        other => panic!("expected workflow_no_worker for a stale claim, got {other:?}"),
    }
    assert_eq!(
        verdict.map(|v| v.health()),
        Some(ExecutionHealth::Stalled),
        "an orphaned claim on a dead queue is a stall, not progress",
    );
}

#[test]
fn claimed_workflow_task_on_a_paused_queue_still_reports_healthy() {
    // A pause is a *claim-time* gate: it stops new claims, it does not stop
    // a handler already executing. A held claim on a covered queue is
    // therefore progressing regardless of the operator hold.
    let task = WorkflowTaskFacts {
        state: "RUNNING".to_string(),
        has_worker: true,
        queue_paused: true,
        ..wf_task()
    };
    assert_eq!(
        classify_workflow_task(&task),
        Some(BlockedOn::HealthyInProgress)
    );
}

#[test]
fn parked_workflow_task_with_nothing_pending_is_still_the_lost_task_verdict() {
    // RUNNING with a NULL worker is *parked*: it advances on a wake, not a
    // claim, so a live worker proves nothing. This is exactly the lost-task
    // shape and its verdict must be unchanged.
    let task = WorkflowTaskFacts {
        state: "RUNNING".to_string(),
        has_worker: false,
        ..wf_task()
    };
    assert_eq!(classify_workflow_task(&task), None);
    assert_eq!(
        classify_execution(&inputs_with_wf_task(task), t(0)),
        Some(BlockedOn::NoPendingWork)
    );
}

#[test]
fn workflow_task_fallback_never_masks_a_specific_activity_verdict() {
    // A wedged activity AND a dead workflow queue: the activity is the
    // actionable root cause and must win. Otherwise the fallback flattens
    // every specific verdict this endpoint exists to produce.
    let inputs = DiagnosisInputs {
        activities: vec![PendingActivityFacts {
            has_live_worker: false,
            ..healthy_activity()
        }],
        workflow_task: Some(WorkflowTaskFacts {
            has_live_worker: false,
            ..wf_task()
        }),
        ..Default::default()
    };
    match classify_execution(&inputs, t(0)) {
        Some(BlockedOn::ActivityNoWorker { ref queue, .. }) => assert_eq!(queue, "email"),
        other => panic!("expected the activity verdict to win, got {other:?}"),
    }
}

#[test]
fn workflow_task_fallback_never_masks_an_awaited_signal() {
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        workflow_task: Some(wf_task()),
        ..Default::default()
    };
    match classify_execution(&inputs, t(0)) {
        Some(BlockedOn::AwaitingSignal {
            ref signal_name, ..
        }) => {
            assert_eq!(signal_name, "approval");
        }
        other => panic!("expected awaiting_signal, got {other:?}"),
    }
}

#[test]
fn absent_workflow_task_leaves_the_lost_task_verdict_unchanged() {
    // The `None` default keeps every pre-existing caller byte-identical.
    assert_eq!(
        classify_execution(&DiagnosisInputs::default(), t(0)),
        Some(BlockedOn::NoPendingWork)
    );
}

fn inputs_with_replay_wait(wait: ReplayWaitFacts) -> DiagnosisInputs {
    DiagnosisInputs {
        replay_waits: vec![wait],
        ..Default::default()
    }
}

#[test]
fn replay_condition_park_is_reported_not_a_lost_task() {
    // `ctx.await_condition` is command-less: it leaves no row in any side
    // table, so without this replay is the ONLY source that can see it.
    let verdict = classify_execution(
        &inputs_with_replay_wait(ReplayWaitFacts {
            wait_kind: "condition".to_string(),
            name: None,
            since: Some(t(-60)),
        }),
        t(0),
    );
    match verdict {
        Some(BlockedOn::AwaitingReplayWait {
            ref wait_kind,
            ref name,
            since,
        }) => {
            assert_eq!(wait_kind, "condition");
            assert_eq!(name.as_ref(), None);
            assert_eq!(since, Some(t(-60)));
        }
        other => panic!("expected awaiting_replay_wait, got {other:?}"),
    }
    assert_eq!(
        verdict.map(|v| v.health()),
        Some(ExecutionHealth::BlockedExternal),
    );
}

#[test]
fn replay_mutex_park_names_the_held_key() {
    match classify_execution(
        &inputs_with_replay_wait(ReplayWaitFacts {
            wait_kind: "mutex".to_string(),
            name: Some("ledger:42".to_string()),
            since: None,
        }),
        t(0),
    ) {
        Some(BlockedOn::AwaitingReplayWait {
            ref wait_kind,
            ref name,
            ..
        }) => {
            assert_eq!(wait_kind, "mutex");
            assert_eq!(name.as_deref(), Some("ledger:42"));
        }
        other => panic!("expected awaiting_replay_wait, got {other:?}"),
    }
}

#[test]
fn replay_wait_never_masks_a_sleeping_timer() {
    // The side tables are authoritative and more precise: a DB timer says
    // exactly when the run wakes, which a generic replay wait cannot.
    let inputs = DiagnosisInputs {
        timers: vec![PendingTimerFacts { fires_at: t(600) }],
        replay_waits: vec![ReplayWaitFacts {
            wait_kind: "condition".to_string(),
            name: None,
            since: None,
        }],
        ..Default::default()
    };
    assert_eq!(
        classify_execution(&inputs, t(0)),
        Some(BlockedOn::SleepingTimer { fires_at: t(600) })
    );
}

#[test]
fn awaited_signal_still_outranks_the_generic_replay_wait() {
    let inputs = DiagnosisInputs {
        awaited_signals: vec![AwaitedSignalFacts {
            signal_name: "approval".to_string(),
            since: None,
        }],
        replay_waits: vec![ReplayWaitFacts {
            wait_kind: "condition".to_string(),
            name: None,
            since: None,
        }],
        ..Default::default()
    };
    match classify_execution(&inputs, t(0)) {
        Some(BlockedOn::AwaitingSignal { .. }) => {}
        other => panic!("expected the dedicated signal verdict, got {other:?}"),
    }
}

#[test]
fn every_blocked_on_kind_is_unique_and_snake_case() {
    // The three new variants must not collide with an existing wire label.
    let kinds = [
        BlockedOn::AwaitingReplayWait {
            wait_kind: "condition".to_string(),
            name: None,
            since: None,
        }
        .kind(),
        BlockedOn::WorkflowNoWorker {
            queue: "q".to_string(),
        }
        .kind(),
        BlockedOn::WorkflowQueuePaused {
            queue: "q".to_string(),
        }
        .kind(),
        BlockedOn::NoPendingWork.kind(),
        BlockedOn::ActivityNoWorker {
            queue: "q".to_string(),
            activity_name: None,
        }
        .kind(),
        BlockedOn::ActivityQueuePaused {
            queue: "q".to_string(),
            activity_name: None,
        }
        .kind(),
    ];
    let unique: std::collections::BTreeSet<_> = kinds.iter().copied().collect();
    assert_eq!(unique.len(), kinds.len(), "duplicate kind label: {kinds:?}");
    for kind in kinds {
        assert!(
            kind.chars().all(|c| c.is_ascii_lowercase() || c == '_'),
            "kind {kind} is not snake_case",
        );
    }
}

#[test]
fn new_verdicts_all_summarize_to_actionable_prose() {
    for verdict in [
        BlockedOn::WorkflowNoWorker {
            queue: "default".to_string(),
        },
        BlockedOn::WorkflowQueuePaused {
            queue: "default".to_string(),
        },
        BlockedOn::AwaitingReplayWait {
            wait_kind: "mutex".to_string(),
            name: Some("ledger:42".to_string()),
            since: None,
        },
        BlockedOn::AwaitingReplayWait {
            wait_kind: "condition".to_string(),
            name: None,
            since: None,
        },
    ] {
        let summary = summarize(&verdict);
        assert!(!summary.is_empty(), "{verdict:?} summarized to nothing");
        assert!(
            !summary.contains("  "),
            "{verdict:?} summary has a doubled space: {summary}",
        );
    }
}

/// `activity_precedence_for_facts` MUST never disagree with
/// `activity_precedence(&classify_pending_activity(..))`. Otherwise the
/// allocation-free ranking pass in the activity fold of
/// `classify_execution` can pick a different winning row than the one it
/// reports. That silently mis-diagnoses a stalled fan-out.
///
/// The sweep varies every branch-relevant field independently. That
/// includes the "flag set but its companion field is absent" fallthrough
/// shapes the guarded branches rely on. So an edit that drifts the two
/// functions apart fails loudly here, in the same commit, not silently at
/// diagnosis time.
///
/// Every `Option<String>` field varies only in `Some`/`None`, since the
/// decision tree never inspects string *content* -- only presence.
/// `PROPTEST_CASES` overrides the (low) default case count; on-disk
/// failure persistence is disabled to keep CI runners artifact-free.
mod activity_precedence_for_facts_props {
    use super::{
        BlockingCircuitPhase, PendingActivityFacts, activity_precedence,
        activity_precedence_for_facts, classify_pending_activity, t,
    };
    use proptest::prelude::*;

    fn config() -> proptest::test_runner::Config {
        let cases = std::env::var("PROPTEST_CASES")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&c| c > 0)
            .unwrap_or(512);
        proptest::test_runner::Config {
            cases,
            failure_persistence: None,
            ..proptest::test_runner::Config::default()
        }
    }

    /// `Some("x")` vs `None` -- the decision tree only ever checks
    /// presence, never content, for every `Option<String>` field below.
    fn opt_string() -> impl Strategy<Value = Option<String>> {
        any::<bool>().prop_map(|present| present.then(|| "x".to_string()))
    }

    fn task_state() -> impl Strategy<Value = String> {
        prop_oneof![Just("PENDING"), Just("RUNNING"), Just("COMPLETED")].prop_map(String::from)
    }

    fn claimant_is_live() -> impl Strategy<Value = Option<bool>> {
        prop_oneof![Just(None), Just(Some(true)), Just(Some(false))]
    }

    fn circuit_phase() -> impl Strategy<Value = Option<BlockingCircuitPhase>> {
        prop_oneof![
            Just(None),
            Just(Some(BlockingCircuitPhase::Open)),
            Just(Some(BlockingCircuitPhase::HalfOpen)),
        ]
    }

    /// The cooldown deadline takes one of four shapes. It is `None`
    /// (unrepresentable/forced), or a deadline already in the past relative
    /// to `now` (`t(0)`). The past deadline covers an already-due row whose
    /// cooldown has already cleared. It can also fall BEFORE the "due later"
    /// `scheduled_at` (`t(10)`), or AFTER it. So the sweep exercises the
    /// `organic_cooldown_clears_by_dispatch` guard's boundary in every case,
    /// not at a single hardcoded `None`.
    fn circuit_cooldown_until() -> impl Strategy<Value = Option<jiff::Timestamp>> {
        prop_oneof![
            Just(None),
            Just(Some(t(-5))),
            Just(Some(t(5))),
            Just(Some(t(15))),
        ]
    }

    // proptest implements `Strategy` for tuples only up to a bounded
    // arity, well under the 16 fields swept here. So the fields form two
    // 7-tuples and a 2-tuple, each under that limit, inside one 3-tuple.
    #[allow(clippy::type_complexity)]
    fn facts() -> impl Strategy<Value = PendingActivityFacts> {
        let group_a = (
            task_state(),
            claimant_is_live(),
            any::<bool>(), // has_live_worker
            any::<bool>(), // queue_paused
            any::<bool>(), // activity_paused
            opt_string(),  // activity_name
            any::<bool>(), // rate_limit_bucket_missing
        );
        let group_b = (
            opt_string(), // rate_limit_key
            circuit_phase(),
            any::<bool>(), // scheduled_at after `now`
            opt_string(),  // last_error
            any::<bool>(), // concurrency_saturated
            opt_string(),  // concurrency_key
            any::<bool>(), // rate_limit_saturated
        );
        // Varied independently of `circuit_phase` on purpose (issue #1193).
        // The "flag set but its companion field says HalfOpen/absent" shape
        // must be swept too. `forced_open` is meaningful only when
        // `circuit_phase == Some(Open)`. The guard in both
        // `activity_precedence_for_facts` and `classify_pending_activity`
        // must handle it being `true` regardless of phase, without
        // desyncing from each other.
        let group_c = (any::<bool>(), circuit_cooldown_until()); // circuit_forced_open, circuit_cooldown_until
        (group_a, group_b, group_c).prop_map(
            |(
                (
                    task_state,
                    claimant_is_live,
                    has_live_worker,
                    queue_paused,
                    activity_paused,
                    activity_name,
                    rate_limit_bucket_missing,
                ),
                (
                    rate_limit_key,
                    circuit_phase,
                    scheduled_after_now,
                    last_error,
                    concurrency_saturated,
                    concurrency_key,
                    rate_limit_saturated,
                ),
                (circuit_forced_open, circuit_cooldown_until),
            )| PendingActivityFacts {
                activity_name,
                queue: "q".to_string(),
                task_state,
                attempt: 1,
                last_error,
                scheduled_at: if scheduled_after_now { t(10) } else { t(-10) },
                rate_limit_key,
                concurrency_key,
                queue_paused,
                activity_paused,
                has_live_worker,
                claimant_is_live,
                circuit_phase,
                circuit_cooldown_until,
                circuit_forced_open,
                rate_limit_saturated,
                rate_limit_bucket_missing,
                concurrency_saturated,
            },
        )
    }

    proptest! {
        #![proptest_config(config())]

        #[test]
        fn matches_classify_then_precedence(facts in facts()) {
            let now = t(0);
            let mirrored = activity_precedence_for_facts(&facts, now);
            let via_classify = activity_precedence(&classify_pending_activity(&facts, now));
            prop_assert_eq!(
                mirrored,
                via_classify,
                "precedence mirror drifted from classify_pending_activity for {:?}",
                facts
            );
        }
    }
}
