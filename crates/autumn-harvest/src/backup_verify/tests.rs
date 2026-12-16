//! Unit tests of the pure vocabulary and the routing decisions.

use super::*;

use jiff::Timestamp;
#[cfg(all(feature = "db", feature = "testing"))]
use uuid::Uuid;

fn finding(class: FindingClass) -> Finding {
    Finding::new(class, Some(0), 1, vec!["x".into()])
}

/// `ExternalAwaitFailed` is the channel for BOTH a
/// transport failure and a resolved non-`COMPLETED` terminal outcome
/// (`execution::read_external_await_outcome`). Only the transport codes may
/// be skipped; the outcome codes assert target-shard state.
///
/// The `unknown_future_code` case pins the allowlist direction. An
/// unrecognised code must be ADJUDICATED. The worst case is then a finding
/// an operator can dismiss, not a silently skipped check.
#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn await_transport_failures_are_an_allowlist_not_a_denylist() {
    use super::probes::is_await_transport_failure;

    for transport in ["target_unknown", "self_await"] {
        assert!(
            is_await_transport_failure(transport),
            "{transport} asserts nothing about the target shard"
        );
    }
    for outcome in [
        "target_failed",
        "target_cancelled",
        "target_timed_out",
        "target_terminated",
        "unknown_future_code",
    ] {
        assert!(
            !is_await_transport_failure(outcome),
            "{outcome} must be adjudicated, not skipped"
        );
    }
}

// ─────────── completion-trigger fire routing (issue #1401) ───────────

#[cfg(all(feature = "db", feature = "testing"))]
fn two_shard_router() -> crate::shard::ShardRouter {
    use crate::types::ShardId;
    crate::shard::ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    )
}

#[cfg(all(feature = "db", feature = "testing"))]
fn resolved_fire(target_workflow_name: &str) -> ResolvedFire {
    ResolvedFire {
        source_exec_id: Uuid::new_v4(),
        trigger_id: Uuid::new_v4(),
        fired_at: Timestamp::now(),
        target_workflow_name: target_workflow_name.to_string(),
        target_shard: None,
    }
}

#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn route_trigger_fires_derives_the_same_target_workflow_id_as_the_relay() {
    let router = two_shard_router();
    let fire = resolved_fire("child_flow");
    let expected_id = format!(
        "completion-trigger-{}-{}",
        fire.trigger_id, fire.source_exec_id
    );
    let target_shard = router
        .pick_for_new_workflow("child_flow", &expected_id)
        .as_i32();
    // Force cross-shard by picking a source different from the hash's
    // pick: the id derivation must not depend on which shard is "source".
    let source_shard = 1 - target_shard;

    let routing = route_trigger_fires(vec![(source_shard, fire)], &router);

    assert_eq!(routing.pending.len(), 1, "a cross-shard fire must be kept");
    assert_eq!(routing.pending[0].target_workflow_id, expected_id);
    assert_eq!(routing.pending[0].target_shard, target_shard);
    assert_eq!(routing.pending[0].source_shard, source_shard);
}

#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn route_trigger_fires_still_adjudicates_a_recorded_same_shard_fire() {
    let router = two_shard_router();
    let mut fire = resolved_fire("child_flow");
    let target_workflow_id = format!(
        "completion-trigger-{}-{}",
        fire.trigger_id, fire.source_exec_id
    );
    let same_shard = router
        .pick_for_new_workflow("child_flow", &target_workflow_id)
        .as_i32();
    // A RECORDED same-shard fire is a historical fact, not a guess.
    // The target can still have rebalanced away since (issue #1401),
    // so it must reach `pending` for adjudication rather than
    // being dropped outright.
    fire.target_shard = Some(same_shard);

    let routing = route_trigger_fires(vec![(same_shard, fire)], &router);

    assert_eq!(
        routing.pending.len(),
        1,
        "a RECORDED same-shard fire must still be adjudicated, in case \
             the target rebalanced away after the atomic commit: {:?}",
        routing.pending
    );
    assert_eq!(routing.pending[0].target_shard, same_shard);
    assert_eq!(routing.pending[0].source_shard, same_shard);
    assert!(
        routing.uncertain.is_empty(),
        "a RECORDED same-shard fire is a historical fact, not a guess, \
             so it must not be flagged uncertain: {:?}",
        routing.uncertain
    );
}

#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn route_trigger_fires_flags_a_reconstructed_same_shard_pick_as_uncertain() {
    let router = two_shard_router();
    // A pre-migration fire: `target_shard` is unset, so this must be
    // re-derived from the router.
    let fire = resolved_fire("child_flow");
    let target_workflow_id = format!(
        "completion-trigger-{}-{}",
        fire.trigger_id, fire.source_exec_id
    );
    let same_shard = router
        .pick_for_new_workflow("child_flow", &target_workflow_id)
        .as_i32();

    let routing = route_trigger_fires(vec![(same_shard, fire)], &router);

    assert!(
        routing.pending.is_empty(),
        "a re-derived same-shard pick must not be adjudicated as a \
             normal cross-shard fire: {:?}",
        routing.pending
    );
    assert_eq!(
        routing.uncertain.len(),
        1,
        "a re-derived same-shard pick cannot rule out a lost cross-shard \
             relay, so it must be flagged uncertain instead of dropped"
    );
    assert_eq!(routing.uncertain_count, 1);
}

#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn route_trigger_fires_bounds_uncertain_samples_but_keeps_an_exact_count() {
    let router = two_shard_router();
    let total = MAX_FINDING_SAMPLES + 2;
    let mut fires = Vec::with_capacity(total);
    while fires.len() < total {
        let fire = resolved_fire("child_flow");
        let target_workflow_id = format!(
            "completion-trigger-{}-{}",
            fire.trigger_id, fire.source_exec_id
        );
        let same_shard = router
            .pick_for_new_workflow("child_flow", &target_workflow_id)
            .as_i32();
        fires.push((same_shard, fire));
    }

    let routing = route_trigger_fires(fires, &router);

    assert_eq!(
        routing.pending,
        [] as [crate::backup_verify::PendingTriggerFire; 0]
    );
    assert_eq!(
        routing.uncertain.len(),
        MAX_FINDING_SAMPLES,
        "the sample list must stay bounded regardless of how many fires matched"
    );
    assert_eq!(
        routing.uncertain_count, total as u64,
        "the count must stay exact even though the sample list is capped"
    );
}

#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn route_trigger_fires_prefers_the_persisted_shard_over_the_router_pick() {
    let router = two_shard_router();
    let mut fire = resolved_fire("child_flow");
    let target_workflow_id = format!(
        "completion-trigger-{}-{}",
        fire.trigger_id, fire.source_exec_id
    );
    let router_pick = router
        .pick_for_new_workflow("child_flow", &target_workflow_id)
        .as_i32();
    // A historical drain: the persisted shard disagrees with what the
    // router would compute today.
    let persisted_shard = 1 - router_pick;
    fire.target_shard = Some(persisted_shard);

    let routing = route_trigger_fires(vec![(router_pick, fire)], &router);

    assert_eq!(
        routing.pending.len(),
        1,
        "the persisted shard differs from the source, so this is cross-shard"
    );
    assert_eq!(
        routing.pending[0].target_shard, persisted_shard,
        "the persisted shard must win over a re-derived router pick"
    );
}

#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn absence_is_decisive_loss_requires_a_restore_point_strictly_before_the_fire() {
    let fired_at = Timestamp::now();

    assert!(
        !absence_is_decisive_loss(fired_at, None, 0),
        "no timestamp signal at all must not be treated as proof of loss"
    );
    assert!(
        absence_is_decisive_loss(
            fired_at,
            Some(fired_at - jiff::SignedDuration::from_secs(1)),
            0
        ),
        "a target restore point strictly before the fire proves the loss"
    );
    assert!(
        !absence_is_decisive_loss(fired_at, Some(fired_at), 0),
        "a restore point exactly at the fire is not proof of loss"
    );
    assert!(
        !absence_is_decisive_loss(
            fired_at,
            Some(fired_at + jiff::SignedDuration::from_secs(1)),
            0
        ),
        "a target shard that progressed past the fire may simply have \
             retained and collected the run"
    );
}

#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn absence_is_decisive_loss_requires_the_gap_to_exceed_the_skew_tolerance() {
    let fired_at = Timestamp::now();
    let max_skew_secs = 60;

    assert!(
        !absence_is_decisive_loss(
            fired_at,
            Some(fired_at - jiff::SignedDuration::from_secs(max_skew_secs)),
            max_skew_secs,
        ),
        "a gap no larger than the configured cross-shard clock-skew \
             tolerance is not proof of loss (issue #1401, Codex follow-up)"
    );
    assert!(
        absence_is_decisive_loss(
            fired_at,
            Some(fired_at - jiff::SignedDuration::from_secs(max_skew_secs + 1)),
            max_skew_secs,
        ),
        "a gap exceeding the skew tolerance is still proof of loss"
    );
}

#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn absence_is_decisive_loss_floors_a_negative_skew_tolerance_at_zero() {
    // `VerifyOptions::max_skew_secs` is a public, unvalidated field
    // (issue #1401). A negative value must not flip the
    // comparison and report a target shard AHEAD of `fired_at` as
    // decisive loss.
    let fired_at = Timestamp::now();

    assert!(
        !absence_is_decisive_loss(
            fired_at,
            Some(fired_at + jiff::SignedDuration::from_secs(30)),
            -60
        ),
        "a target shard ahead of fired_at is proof of life, not loss, \
             regardless of a negative configured tolerance"
    );
    assert!(
        absence_is_decisive_loss(
            fired_at,
            Some(fired_at - jiff::SignedDuration::from_secs(1)),
            -60
        ),
        "a negative tolerance floors to zero, so any positive gap is still \
             decisive loss"
    );
}

#[test]
#[cfg(all(feature = "db", feature = "testing"))]
fn absence_is_decisive_loss_clamps_a_skew_tolerance_too_large_for_a_chrono_duration() {
    // `VerifyOptions::max_skew_secs` is a public, unvalidated field
    // (issue #1401). `chrono::Duration::seconds` panics when its
    // argument overflows the representable range. This must return a
    // finding instead of aborting the whole verify run.
    let fired_at = Timestamp::now();

    assert!(
        !absence_is_decisive_loss(
            fired_at,
            Some(fired_at - jiff::SignedDuration::from_secs(30)),
            i64::MAX
        ),
        "an out-of-range tolerance means \"treat as unbounded,\" so a \
             small gap must still read as proof of life, not a panic"
    );
}

/// `host=alias-a&hostaddr=X` and `host=alias-b&hostaddr=X` reach the SAME
/// database. Folding hostaddr into the hostname set made identity require
/// matching hostname *text*, so the guard waved the run through against
/// production.
#[test]
#[cfg(feature = "db")]
fn dsn_guard_matches_on_a_shared_hostaddr_despite_different_hostnames() {
    assert!(dsn_targets_same_database(
        "postgres://u@scratch-alias/harvest?hostaddr=10.0.0.5",
        "postgres://u@prod-alias/harvest?hostaddr=10.0.0.5",
    ));
    // A shared address is only a match when port and database agree too.
    assert!(!dsn_targets_same_database(
        "postgres://u@scratch-alias/scratch?hostaddr=10.0.0.5",
        "postgres://u@prod-alias/harvest?hostaddr=10.0.0.5",
    ));
    assert!(!dsn_targets_same_database(
        "postgres://u@a/harvest?hostaddr=10.0.0.6",
        "postgres://u@b/harvest?hostaddr=10.0.0.5",
    ));
}

/// A NUMERIC `host` is an address, not a name: it needs no DNS to compare
/// against the `hostaddr` of the other side. Keeping it in the hostname set
/// meant that `host=10.0.0.5` and `host=prod-alias&hostaddr=10.0.0.5` (the
/// same TCP destination) overlapped in neither set. The guard then waved a
/// production target through.
///
/// This is NOT the documented name-vs-address limit: that one genuinely
/// requires resolving a name, which the guard deliberately will not do.
#[test]
#[cfg(feature = "db")]
fn dsn_guard_matches_a_numeric_host_against_a_hostaddr() {
    assert!(
        dsn_targets_same_database(
            "postgres://u@10.0.0.5/harvest",
            "postgres://u@prod-alias/harvest?hostaddr=10.0.0.5",
        ),
        "a numeric host IS the address the other side pins"
    );
    // Symmetric: the pinned side may be the candidate.
    assert!(dsn_targets_same_database(
        "postgres://u@scratch-alias/harvest?hostaddr=10.0.0.5",
        "postgres://u@10.0.0.5/harvest",
    ));
    // IPv6 spellings of one address must not be compared as raw text.
    assert!(
        dsn_targets_same_database(
            "postgres://u@[0:0:0:0:0:0:0:1]/harvest",
            "postgres://u@prod-alias/harvest?hostaddr=::1",
        ),
        "IPv6 forms of the same address must normalise"
    );
    // The control: a DIFFERENT address must still be a genuine scratch
    // target, so the fix widens matching only where the address is shared.
    assert!(!dsn_targets_same_database(
        "postgres://u@10.0.0.6/harvest",
        "postgres://u@prod-alias/harvest?hostaddr=10.0.0.5",
    ));
    // And two numeric hosts still compare to each other as before.
    assert!(dsn_targets_same_database(
        "postgres://u@10.0.0.5/harvest",
        "postgres://u@10.0.0.5/harvest",
    ));
}

/// A multi-host failover DSN that merely LISTS production still reaches it,
/// so one shared endpoint is enough to trip the guard.
#[test]
#[cfg(feature = "db")]
fn dsn_guard_matches_when_a_multi_host_dsn_lists_the_live_host() {
    assert!(dsn_targets_same_database(
        "postgres://u@scratch.internal,prod.internal/harvest",
        "postgres://u@prod.internal/harvest",
    ));
}

/// A replayed history that ends in a workflow ERROR is not clean. These
/// samples are non-terminal runs, so the recorded history contains no
/// terminal failure. The deployed handler errors where the live run did
/// not. The engine's own canary counts this as `replay_failed`.
#[test]
fn replay_workflow_failure_is_incoherent_never_clean() {
    assert_eq!(
        FindingClass::ReplayWorkflowFailed.severity(),
        FindingSeverity::Incoherent
    );
    let summary = ReplaySummary {
        sampled: 1,
        failed: 1,
        ..ReplaySummary::default()
    };
    // It counts as verification actually having happened...
    assert!(summary.verified());
    // ...and it must not be silently folded into `clean`.
    assert_eq!(summary.clean, 0);
    assert_eq!(
        classify_status(&[finding(FindingClass::ReplayWorkflowFailed)], false),
        VerifyStatus::Incoherent
    );
}

/// A caller that recorded an external request as DELIVERED asserts durable
/// state on the target shard; a target restored before the effect landed
/// contradicts it. Same severity as its child-workflow analogue.
#[test]
fn a_lost_external_effect_is_incoherent_like_a_rolled_back_child_terminal() {
    assert_eq!(
        FindingClass::ExternalEffectRolledBack.severity(),
        FindingClass::ChildTerminalRolledBack.severity()
    );
    assert_eq!(
        classify_status(&[finding(FindingClass::ExternalEffectRolledBack)], false),
        VerifyStatus::Incoherent
    );
}

#[test]
fn severity_truth_table_is_pinned_for_every_class() {
    // EXHAUSTIVE by construction: the expected table is matched against
    // `FindingClass::ALL`. So demoting any single class fails here. That
    // mutation previously survived every test in this module. Adding a
    // class without deciding its severity fails here too.
    //
    // Severity is the whole product: it decides the exit code, and
    // therefore whether an operator starts workers on a broken fleet.
    use FindingSeverity::{Advisory, Incoherent, Reclaimable, Undetermined};
    let expected: &[(FindingClass, FindingSeverity)] = &[
        // Heals itself once workers start.
        (FindingClass::DeadWorkerRunningTask, Reclaimable),
        (FindingClass::TimedOutTask, Reclaimable),
        (FindingClass::WorkflowDeadlineExpired, Reclaimable),
        (FindingClass::ExpiredScheduleClaim, Reclaimable),
        (FindingClass::ExpiredSessionLease, Reclaimable),
        (FindingClass::ExpiredMutexLease, Reclaimable),
        (FindingClass::InflightCompletionDelivery, Reclaimable),
        (FindingClass::PendingExternalRequest, Reclaimable),
        // A broken invariant: no scanner repairs these.
        (FindingClass::DanglingTaskExecution, Incoherent),
        (FindingClass::DanglingEventExecution, Incoherent),
        (FindingClass::ExternalTargetMissing, Incoherent),
        (FindingClass::ChildExecutionMissing, Incoherent),
        (FindingClass::WedgedScheduleClaim, Incoherent),
        (FindingClass::ChildTerminalRolledBack, Incoherent),
        (FindingClass::ExternalEffectRolledBack, Incoherent),
        (FindingClass::ReplayDivergence, Incoherent),
        (FindingClass::ReplayWorkflowFailed, Incoherent),
        (FindingClass::CompletionTriggerFireLost, Incoherent),
        (FindingClass::DuplicateEventId, Incoherent),
        (FindingClass::ExternalEffectUnverifiable, Advisory),
        // Worth an operator's eye; does not fail the gate.
        (FindingClass::RestorePointSkew, Advisory),
        (FindingClass::ReplaySkippedNoHandler, Advisory),
        (FindingClass::HistoryUnreadable, Advisory),
        (FindingClass::UninspectedShardReference, Advisory),
        (FindingClass::WorkflowIdTargetUnchecked, Advisory),
        // Looked at nothing -- never a pass.
        (FindingClass::ProbeFailed, Undetermined),
        (FindingClass::RetentionUnproven, Undetermined),
        (FindingClass::CompletionTriggerFireUnproven, Undetermined),
    ];
    assert_eq!(
        expected.len(),
        FindingClass::ALL.len(),
        "every class must have a pinned severity"
    );
    for (class, want) in expected {
        assert_eq!(
            class.severity(),
            *want,
            "{class} severity changed -- this changes the exit code"
        );
    }
    for class in FindingClass::ALL {
        assert!(
            expected.iter().any(|(c, _)| *c == class),
            "{class} is not pinned in the severity truth table"
        );
    }
}

#[test]
fn every_class_has_a_stable_name_and_explanation() {
    let mut names: Vec<&str> = FindingClass::ALL.iter().map(|c| c.as_str()).collect();
    let total = names.len();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), total, "class names must be unique");
    for class in FindingClass::ALL {
        assert!(
            !class.explanation().is_empty(),
            "{class} needs an explanation"
        );
    }
}

#[test]
fn every_reclaimable_class_names_the_mechanism_that_heals_it() {
    // A "reclaimable" verdict is an assurance to the operator; the report
    // must always say WHAT will heal it, never just "do not worry".
    for class in FindingClass::ALL {
        if class.severity() == FindingSeverity::Reclaimable {
            let text = class.explanation();
            assert!(
                text.contains("reclaim")
                    || text.contains("re-attempt")
                    || text.contains("re-claim")
                    || text.contains("sealed")
                    || text.contains("BROKEN")
                    || text.contains("granted"),
                "{class}: reclaimable explanation must name the healing mechanism, got {text:?}"
            );
        }
    }
}

#[test]
fn class_severity_is_a_total_function_of_the_class() {
    // Calling severity() twice on the same class must agree; this is what
    // lets Finding carry a denormalised severity safely.
    for class in FindingClass::ALL {
        assert_eq!(class.severity(), class.severity());
        assert_eq!(
            Finding::new(class, None, 0, vec![]).severity,
            class.severity()
        );
    }
}

#[test]
fn an_unrunnable_probe_is_undetermined_never_a_pass() {
    // The regression this guards: a "restore" that produced an unmigrated
    // (empty) database makes every probe error on a missing table. Folded
    // into an advisory, it made the report read `resumable_with_reclaim`
    // and exit 0. That told an operator to start workers against a
    // database with no harvest schema at all.
    assert_eq!(
        FindingClass::ProbeFailed.severity(),
        FindingSeverity::Undetermined
    );
    let f = finding(FindingClass::ProbeFailed);
    assert_eq!(classify_status([&f], false), VerifyStatus::Unavailable);
}

#[test]
fn undetermined_outranks_incoherent_and_reclaimable() {
    let probe = finding(FindingClass::ProbeFailed);
    let broken = finding(FindingClass::DanglingTaskExecution);
    let reclaim = finding(FindingClass::DeadWorkerRunningTask);
    assert_eq!(
        classify_status([&reclaim, &broken, &probe], false),
        VerifyStatus::Unavailable,
        "a run that could not look must never claim to have found the whole picture"
    );
}

#[test]
fn advisory_classes_never_escalate_the_verdict() {
    // The mirror of the above. A genuinely-advisory class (a single
    // unreadable history among many replayed) must NOT be undetermined.
    // Else every partially-readable restore fails the drill.
    for class in [
        FindingClass::HistoryUnreadable,
        FindingClass::ReplaySkippedNoHandler,
        FindingClass::RestorePointSkew,
        FindingClass::UninspectedShardReference,
    ] {
        let f = finding(class);
        assert_eq!(
            classify_status([&f], false),
            VerifyStatus::ResumableWithReclaim,
            "{class} must stay advisory"
        );
    }
}

#[test]
fn classify_status_prefers_unavailable_over_everything() {
    let f = finding(FindingClass::DanglingTaskExecution);
    assert_eq!(classify_status([&f], true), VerifyStatus::Unavailable);
    assert_eq!(classify_status([], true), VerifyStatus::Unavailable);
}

#[test]
fn classify_status_incoherent_beats_reclaimable() {
    let ok = finding(FindingClass::DeadWorkerRunningTask);
    let bad = finding(FindingClass::ChildTerminalRolledBack);
    assert_eq!(
        classify_status([&ok, &bad], false),
        VerifyStatus::Incoherent
    );
}

#[test]
fn a_normal_restore_is_resumable_not_a_failure() {
    // The load-bearing anti-cry-wolf property: a restore that produced ONLY
    // the expected in-flight artifacts must exit 0.
    let expected: Vec<Finding> = [
        FindingClass::DeadWorkerRunningTask,
        FindingClass::ExpiredScheduleClaim,
        FindingClass::ExpiredSessionLease,
        FindingClass::ExpiredMutexLease,
        FindingClass::InflightCompletionDelivery,
        FindingClass::PendingExternalRequest,
    ]
    .into_iter()
    .map(finding)
    .collect();
    assert_eq!(
        classify_status(expected.iter(), false),
        VerifyStatus::ResumableWithReclaim
    );
    let report = RestoreVerifyReport::assemble(Timestamp::now(), vec![], expected);
    assert_eq!(report.exit_code(), 0);
}

#[test]
fn classify_status_clean_when_nothing_found() {
    assert_eq!(classify_status([], false), VerifyStatus::Clean);
}

#[test]
fn exit_codes_distinguish_incoherent_from_undetermined() {
    let shard = ShardVerifyReport::unreachable(1, "postgres://h/db", "connection refused");
    let unavailable = RestoreVerifyReport::assemble(Timestamp::now(), vec![shard], vec![]);
    assert_eq!(unavailable.status, VerifyStatus::Unavailable);
    assert_eq!(unavailable.exit_code(), 2);

    let incoherent = RestoreVerifyReport::assemble(
        Timestamp::now(),
        vec![],
        vec![finding(FindingClass::ChildExecutionMissing)],
    );
    assert_eq!(incoherent.exit_code(), 1);
}

#[test]
fn assemble_tallies_severities_and_merges_replay() {
    let shard = ShardVerifyReport {
        shard_id: 0,
        dsn: "postgres://h/db".into(),
        reachable: true,
        unreachable_reason: None,
        latest_event_at: None,
        non_terminal_executions: Some(3),
        replay: ReplaySummary {
            sampled: 3,
            clean: 2,
            divergent: 1,
            ..ReplaySummary::default()
        },
        findings: vec![finding(FindingClass::DeadWorkerRunningTask)],
    };
    let report = RestoreVerifyReport::assemble(
        Timestamp::now(),
        vec![shard],
        vec![finding(FindingClass::ReplayDivergence)],
    );
    assert_eq!(report.replay.clean, 2);
    assert_eq!(report.replay.divergent, 1);
    assert_eq!(report.totals_by_severity.get("reclaimable"), Some(&1));
    assert_eq!(report.totals_by_severity.get("incoherent"), Some(&1));
    assert!(report.detected(FindingClass::ReplayDivergence));
    assert!(!report.detected(FindingClass::ExpiredMutexLease));
}

#[test]
fn replay_summary_is_not_verified_when_everything_was_skipped() {
    let skipped = ReplaySummary {
        sampled: 10,
        skipped_no_handler: 10,
        ..ReplaySummary::default()
    };
    assert!(
        !skipped.verified(),
        "a run that replayed nothing must not claim replay was verified"
    );
    let real = ReplaySummary {
        sampled: 1,
        clean: 1,
        ..ReplaySummary::default()
    };
    assert!(real.verified());
}

#[test]
fn replay_summary_is_not_verified_while_a_history_went_unread() {
    // The bug: a run that replayed some histories clean but never even
    // READ others must not report `verified() == true`. That field is
    // read as "check (a) actually ran" (runbook 4.3). An unreadable
    // history is a failure to look, not a declared, honest skip.
    let partial = ReplaySummary {
        sampled: 3,
        clean: 2,
        unreadable: 1,
        ..ReplaySummary::default()
    };
    assert!(
        !partial.verified(),
        "a history that was never read must not be reported as covered: {partial:?}"
    );
}

#[test]
fn replay_summary_merge_is_additive() {
    let mut a = ReplaySummary {
        sampled: 2,
        clean: 1,
        divergent: 1,
        ..ReplaySummary::default()
    };
    a.merge(ReplaySummary {
        sampled: 3,
        clean: 1,
        skipped_no_handler: 2,
        ..ReplaySummary::default()
    });
    assert_eq!(a.sampled, 5);
    assert_eq!(a.clean, 2);
    assert_eq!(a.divergent, 1);
    assert_eq!(a.skipped_no_handler, 2);
}

#[test]
fn compute_skew_needs_two_timestamps() {
    let t0 = Timestamp::now();
    assert_eq!(compute_skew([]), None);
    assert_eq!(compute_skew([Some(t0)]), None);
    assert_eq!(compute_skew([Some(t0), None]), None);
    assert_eq!(
        compute_skew([Some(t0), Some(t0 + jiff::SignedDuration::from_secs(90))]),
        Some(90)
    );
    // Order-independent, and uses the widest pair, not adjacent pairs.
    assert_eq!(
        compute_skew([
            Some(t0 + jiff::SignedDuration::from_secs(120)),
            Some(t0),
            Some(t0 + jiff::SignedDuration::from_secs(30)),
        ]),
        Some(120)
    );
}

#[test]
fn finding_samples_are_bounded() {
    let many: Vec<String> = (0..100).map(|i| i.to_string()).collect();
    let f = Finding::new(FindingClass::TimedOutTask, Some(0), 100, many);
    assert_eq!(f.samples.len(), MAX_FINDING_SAMPLES);
    assert_eq!(f.count, 100, "count must report the true population");
}

#[test]
fn truncated_is_derived_not_hardcoded() {
    // Every cross-shard/replay call site builds a `Finding` straight from
    // `Finding::new`, with no `with_truncated` call. Before the fix,
    // `truncated` was hard-coded `false` there, so a report with more than
    // `MAX_FINDING_SAMPLES` matches asserted its enumeration was complete
    // when it was not.
    let many: Vec<String> = (0..30).map(|i| i.to_string()).collect();
    let f = Finding::new(FindingClass::ChildExecutionMissing, None, 30, many);
    assert!(
        f.truncated,
        "more matches than samples must be reported truncated"
    );

    let few = vec!["only-one".to_string()];
    let g = Finding::new(FindingClass::ChildExecutionMissing, None, 1, few);
    assert!(!g.truncated, "a complete enumeration is not truncated");
}

#[test]
fn truncated_is_derived_from_count_even_when_samples_arrive_pre_clipped() {
    // Issue #1205's truncation fix, extended. `replay_sample` caps each
    // class's sample vector at `MAX_FINDING_SAMPLES` as it accumulates,
    // independently of this constructor. `ReplaySummary`'s count keeps
    // growing past that cap. Comparing pre-clip length alone (the first
    // version of this fix) never sees a vector already at exactly the
    // cap. It reports `false` on a genuinely partial enumeration.
    let exactly_capped: Vec<String> = (0..MAX_FINDING_SAMPLES).map(|i| i.to_string()).collect();
    let f = Finding::new(FindingClass::HistoryUnreadable, Some(0), 21, exactly_capped);
    assert_eq!(f.samples.len(), MAX_FINDING_SAMPLES);
    assert!(
        f.truncated,
        "count (21) exceeding even a pre-clipped sample vector must still read truncated"
    );
}

#[test]
fn a_detail_only_finding_with_no_samples_is_never_truncated() {
    // Issue #1205's truncation fix, extended again. `RestorePointSkew`
    // and similar findings name ONE condition via `detail`. They use
    // `count: 1` and an empty `samples` vec by convention. `count` there
    // is not a row total to compare against `samples.len()`.
    // `count > samples.len()` alone reads that as `1 > 0`, wrongly
    // truncated. `with_truncated(false)` cannot undo it, since the
    // override now only ORs in.
    let f = Finding::new(FindingClass::RestorePointSkew, None, 1, Vec::new())
        .with_detail("newest-event timestamps differ by 90s across shards");
    assert!(
        !f.truncated,
        "a detail-only finding names one condition, not an unlisted population: {f:#?}"
    );
}

#[test]
fn with_truncated_ors_in_rather_than_overwrites() {
    // The bounded per-class probe path knows about a truncation the
    // constructor cannot see: a `LIMIT`ed query whose `total` exceeds
    // the returned rows. It passes that via `with_truncated`. The
    // override must never turn an already-derived `true` back to `false`.
    let many: Vec<String> = (0..30).map(|i| i.to_string()).collect();
    let f = Finding::new(FindingClass::ChildExecutionMissing, None, 30, many).with_truncated(false);
    assert!(
        f.truncated,
        "with_truncated(false) must not clear a derived truncation"
    );
}

#[test]
// `tokio-postgres` (the guard's parser) is a `db`-feature dependency, so
// the guard itself only exists in a `db` build.
#[cfg(feature = "db")]
fn dsn_guard_matches_on_host_port_database_only() {
    // Same database reached with a different user/password is STILL the
    // same database — that is the mistake the guard exists to catch.
    assert!(dsn_targets_same_database(
        "postgres://readonly:pw@db.prod:5432/harvest",
        "postgres://app:other@db.prod:5432/harvest"
    ));
    // Default port is normalised.
    assert!(dsn_targets_same_database(
        "postgres://db.prod/harvest",
        "postgres://db.prod:5432/harvest"
    ));
    // Host case is normalised.
    assert!(dsn_targets_same_database(
        "postgres://DB.PROD:5432/harvest",
        "postgres://db.prod:5432/harvest"
    ));
    // Query parameters are ignored.
    assert!(dsn_targets_same_database(
        "postgres://db.prod/harvest?sslmode=require",
        "postgres://db.prod/harvest"
    ));
}

#[test]
// `tokio-postgres` (the guard's parser) is a `db`-feature dependency, so
// the guard itself only exists in a `db` build.
#[cfg(feature = "db")]
fn dsn_guard_distinguishes_a_genuine_scratch_target() {
    assert!(!dsn_targets_same_database(
        "postgres://db.prod:5432/harvest_scratch",
        "postgres://db.prod:5432/harvest"
    ));
    assert!(!dsn_targets_same_database(
        "postgres://scratch.host:5432/harvest",
        "postgres://db.prod:5432/harvest"
    ));
    assert!(!dsn_targets_same_database(
        "postgres://db.prod:5433/harvest",
        "postgres://db.prod:5432/harvest"
    ));
}

#[test]
// `tokio-postgres` (the guard's parser) is a `db`-feature dependency, so
// the guard itself only exists in a `db` build.
#[cfg(feature = "db")]
fn dsn_guard_fails_closed_on_an_unreadable_dsn() {
    // A guard that cannot parse the DSN must refuse, not wave through.
    assert!(dsn_targets_same_database(
        "not a dsn",
        "postgres://db/harvest"
    ));
    assert!(dsn_targets_same_database("postgres://db/harvest", ""));
    assert!(dsn_targets_same_database(
        "mysql://db/harvest",
        "postgres://db/harvest"
    ));
}

/// libpq defaults the database name to the CONNECTION USER. So does the
/// server, because tokio-postgres omits `database` from the startup packet
/// when `dbname` is unset. Storing `""` for an omitted `dbname` made
/// `postgres://harvest@prod-host` compare unequal to
/// `postgres://ops@prod-host/harvest`, though both land on database
/// `harvest`. The guard then waved a production target through without
/// the acknowledgement.
// `tokio-postgres` (the guard's parser) is a `db`-feature dependency, so
// the guard itself only exists in a `db` build.
#[test]
#[cfg(feature = "db")]
fn dsn_guard_defaults_an_omitted_database_to_the_connection_user() {
    // The mistake this exists to catch: user `harvest` with no dbname IS
    // database `harvest`.
    assert!(dsn_targets_same_database(
        "postgres://harvest@prod-host",
        "postgres://ops@prod-host/harvest"
    ));
    // Symmetric -- the omission may be on either side.
    assert!(dsn_targets_same_database(
        "postgres://ops@prod-host/harvest",
        "postgres://harvest@prod-host"
    ));
    // Both omitted, same user: same database.
    assert!(dsn_targets_same_database(
        "postgres://harvest@prod-host",
        "postgres://harvest@prod-host"
    ));
    // Still discriminating: a different user with no dbname is a
    // different database, so a genuine scratch target is not blocked.
    assert!(!dsn_targets_same_database(
        "postgres://scratch@prod-host",
        "postgres://ops@prod-host/harvest"
    ));
}

/// With neither `dbname` nor `user` present, the database name is the OS
/// username of whoever connects. It is not knowable here, and it differs
/// between the operator's machine and the deployed config. A guard that
/// cannot determine the identity must refuse, not guess.
// `tokio-postgres` (the guard's parser) is a `db`-feature dependency, so
// the guard itself only exists in a `db` build.
#[test]
#[cfg(feature = "db")]
fn dsn_guard_fails_closed_when_the_database_name_is_unknowable() {
    assert!(dsn_targets_same_database(
        "postgres://prod-host",
        "postgres://ops@prod-host/scratch"
    ));
    assert!(dsn_targets_same_database(
        "postgres://ops@prod-host/scratch",
        "postgres://prod-host"
    ));
}

#[test]
fn redact_dsn_removes_the_password() {
    let redacted = redact_dsn("postgres://app:hunter2@db.prod:5432/harvest");
    assert!(!redacted.contains("hunter2"), "got {redacted}");
    assert!(redacted.contains("db.prod"));
    assert!(redacted.contains("harvest"));
    assert_eq!(redact_dsn("::: not a dsn :::"), "<unparseable dsn>");
}

#[test]
fn redact_dsn_withholds_any_password_bearing_query_key() {
    // `sslpassword` is a libpq option like `password`, and matching the
    // exact word let it through whole. The keyword-form scanner already
    // used a `contains` rule. The URL form must not be laxer. Else the same
    // secret is redacted or not depending on how the DSN was spelled.
    for dsn in [
        "postgres://db.prod/harvest?password=hunter2",
        "postgres://db.prod/harvest?sslpassword=hunter2",
        "postgres://db.prod/harvest?sslmode=require&sslpassword=hunter2",
        "postgres://db.prod/harvest?SSLPassword=hunter2",
    ] {
        let redacted = redact_dsn(dsn);
        assert!(
            !redacted.contains("hunter2"),
            "credential leaked from {dsn}: {redacted}"
        );
        assert_eq!(redacted, "<redacted dsn>", "from {dsn}");
    }

    // A DSN with no secret in the query keeps its identity: an operator
    // needs to know which database a failure was about.
    let plain = redact_dsn("postgres://db.prod/harvest?sslmode=require");
    assert!(plain.contains("db.prod"), "got {plain}");
}

/// A DSN missing `/` after the scheme still parses. Dropping both
/// slashes gives a "cannot-be-a-base" URL. Dropping only the second
/// gives an ordinary base URL with a path and no host. Neither has a
/// `host()`, so the credential in the tail is not redacted.
#[test]
fn redact_dsn_withholds_a_hostless_dsn() {
    for dsn in [
        "postgres:hunter2",
        "postgres:user:hunter2@host/db",
        "postgres:user:hunter2@host/db?a=1",
        " postgres:user:hunter2@host/db",
        "POSTGRESQL:user:hunter2@host/db",
        "postgres:/user:hunter2@host/db",
    ] {
        let redacted = redact_dsn(dsn);
        assert_eq!(
            redacted, "<unparseable dsn>",
            "credential leaked from {dsn}: {redacted}"
        );
    }

    // A DSN with a host redacts and keeps its identity, as before.
    assert!(redact_dsn("postgres://app:hunter2@db.prod:5432/harvest").contains("db.prod"));
    assert!(redact_dsn("postgres://user:hunter2@[::1]/dbname").contains("[::1]"));
}

/// A hostless DSN is withheld even with no credential in it.
/// `postgresql:///harvest` is the libpq form for the default
/// Unix-domain socket. See
/// `redact_dsn_withholds_a_credential_hidden_by_percent_encoding` for
/// why this function does not try to tell the two cases apart.
#[test]
fn redact_dsn_withholds_a_hostless_unix_socket_dsn_too() {
    for dsn in [
        "postgresql:///harvest",
        "postgresql:///harvest?host=%2Fvar%2Frun%2Fpostgresql",
    ] {
        assert_eq!(redact_dsn(dsn), "<unparseable dsn>", "from {dsn}");
    }
}

/// A scan for `@` in the path cannot safely spare a hostless DSN with no
/// credential while still catching one that has one. Percent-encoding
/// hides the `@`; the credential stays readable once decoded.
#[test]
fn redact_dsn_withholds_a_credential_hidden_by_percent_encoding() {
    let dsn = "postgres:/user:hunter2%40host/db";
    assert_eq!(redact_dsn(dsn), "<unparseable dsn>", "from {dsn}");
}

#[test]
fn read_only_session_sql_is_a_session_setting_not_a_write() {
    let sql = READ_ONLY_SESSION_SQL.to_ascii_uppercase();
    assert!(sql.starts_with("SET SESSION"));
    for forbidden in ["INSERT", "UPDATE", "DELETE", "TRUNCATE", "DROP", "ALTER"] {
        assert!(!sql.contains(forbidden), "must not contain {forbidden}");
    }
    assert!(sql.contains("READ ONLY"));
}
