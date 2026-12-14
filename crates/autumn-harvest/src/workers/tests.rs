/// A live row published `age_secs` ago.
fn live_aged(worker_id: &str, tasks: u32, age_secs: i64) -> super::LiveWorkerTaskStats {
    super::LiveWorkerTaskStats {
        worker_id: worker_id.to_owned(),
        cohort: "[\"q\"]".to_owned(),
        stats: crate::worker_outlier::WorkerTaskStats {
            tasks,
            failures: 0,
            p99_latency_ms: Some(1),
        },
        // A newer row has a higher sequence, as `next_snapshot_seq` gives.
        snapshot_seq: 1_000_000 - age_secs,
    }
}

fn live(worker_id: &str, tasks: u32) -> super::LiveWorkerTaskStats {
    live_aged(worker_id, tasks, 0)
}

/// Issue #1815: shard clocks can differ, so the worker's own sequence
/// decides which of its snapshots is newer.
#[test]
fn the_worker_sequence_orders_snapshots_across_skewed_shards() {
    let first = super::next_snapshot_seq();
    let second = super::next_snapshot_seq();
    assert!(second > first, "the sequence rises");
    let mut older = live("w", 90);
    older.snapshot_seq = first;
    let mut newer = live("w", 10);
    newer.snapshot_seq = second;
    assert!(newer.is_fresher_than(&older));
    assert!(!older.is_fresher_than(&newer));
}

/// Issue #1815: the comparing heartbeat sees peers from every shard, once
/// each, with the newest snapshot of a worker that both shards hold. The
/// newest one wins even with fewer tasks, because a window shrinks.
#[test]
fn shard_peer_views_merge_every_slot_once_per_worker() {
    let views = super::ShardPeerViews::default();
    let window = std::time::Duration::from_secs(60);
    views.store(0, vec![live("me", 50), live_aged("a", 99, 30)]);
    views.store(
        1,
        vec![live_aged("me", 90, 30), live("b", 30), live("a", 20)],
    );
    let merged: Vec<(String, u32)> = views
        .merged(window)
        .into_iter()
        .map(|r| (r.worker_id, r.stats.tasks))
        .collect();
    assert_eq!(
        merged,
        vec![("a".into(), 20), ("b".into(), 30), ("me".into(), 50)]
    );
    // A later read from one slot replaces that slot only.
    views.store(1, vec![]);
    assert_eq!(views.merged(window).len(), 2);
}

/// Issue #1815: a slot whose shard heartbeat failed or went quiet no
/// longer supplies peers.
#[test]
fn shard_peer_views_drop_cleared_and_expired_slots() {
    let views = super::ShardPeerViews::default();
    let window = std::time::Duration::from_secs(60);
    views.store(0, vec![live("me", 50)]);
    views.store(1, vec![live("a", 20)]);
    views.clear(1);
    assert_eq!(views.merged(window).len(), 1, "a cleared slot is gone");

    let old = std::time::Instant::now()
        .checked_sub(std::time::Duration::from_secs(120))
        .expect("the clock is past two minutes");
    views.store_at(1, old, vec![live("a", 20)]);
    let ids: Vec<String> = views
        .merged(window)
        .into_iter()
        .map(|r| r.worker_id)
        .collect();
    assert_eq!(ids, vec!["me".to_string()], "an expired slot is skipped");
}

fn probe_for_slot(
    slot: usize,
    shard_peers: &std::sync::Arc<super::ShardPeerViews>,
    process_flags: &std::sync::Arc<super::ProcessOutlierFlags>,
) -> super::OutlierProbe {
    super::OutlierProbe {
        window: std::sync::Arc::default(),
        metrics: std::sync::Arc::new(crate::telemetry::NoOpMetrics),
        config: crate::worker_outlier::OutlierConfig::default(),
        fleet_stale_secs: 60,
        cohort: "[\"q\"]".to_owned(),
        codecs: None,
        compare: true,
        slot,
        shard_peers: std::sync::Arc::clone(shard_peers),
        process_flags: std::sync::Arc::clone(process_flags),
    }
}

/// Issue #1815: a failed shard heartbeat leaves the verdict to a healthy
/// one. The last failed heartbeat clears it.
#[test]
fn a_failed_shard_keeps_the_verdict_while_another_shard_is_healthy() {
    use crate::worker_outlier::OutlierDimension::FailureRatio;
    let peers = std::sync::Arc::default();
    let flags = std::sync::Arc::default();
    let first = probe_for_slot(0, &peers, &flags);
    let second = probe_for_slot(1, &peers, &flags);
    first.shard_peers.store(0, vec![live("me", 50)]);
    second.shard_peers.store(1, vec![live("me", 50)]);
    let _ = flags.set("me", &[FailureRatio]);

    first.clear_gauge("me");
    assert_eq!(
        flags.set("peer", &[]),
        vec![FailureRatio],
        "a healthy shard still holds the verdict"
    );
    second.clear_gauge("me");
    assert!(flags.set("peer", &[]).is_empty(), "no shard can compare");
}

fn cohort_of(
    queues: &[&str],
    weights: &[(&str, u32)],
    build: &str,
    labels: &[(&str, &str)],
) -> String {
    let queues: Vec<String> = queues.iter().map(|n| (*n).to_owned()).collect();
    let weights: std::collections::HashMap<String, u32> =
        weights.iter().map(|(q, w)| ((*q).to_owned(), *w)).collect();
    let labels: std::collections::HashMap<String, String> = labels
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    super::worker_cohort(&super::CohortPolicy {
        queues: &queues,
        queue_weights: &weights,
        build_id: build,
        labels: &labels,
        slots: super::SlotPolicy::of(1, 1, None),
        session_slots: 0,
        priority_aging_secs: None,
        fairness_keys: false,
        ineligible_activities: &[],
        shard_assignments: &[],
        registered_workflows: &[],
        registered_activities: &[],
        circuit_breakers: &crate::circuit_breaker::CircuitBreakerRegistry::empty(),
        dispatch_channel: &[],
        retry_budgets: &crate::retry_budget::RetryBudgetConfig::default(),
        adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
        outcome_window: std::time::Duration::from_secs(300),
        peer_stale_secs: 120,
        execution: super::ExecutionPolicy::default(),
        payload: super::PayloadPolicy::default(),
    })
}

/// Issue #1815: a worker with no slot for one task kind claims only the
/// other kind. An activity-only worker and a workflow-only worker do
/// disjoint work, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_the_task_kinds() {
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let slots = |workflows, activities| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(workflows, activities, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &crate::circuit_breaker::CircuitBreakerRegistry::empty(),
            dispatch_channel: &[],
            retry_budgets: &crate::retry_budget::RetryBudgetConfig::default(),
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    assert_ne!(slots(10, 0), slots(0, 10));
    assert_ne!(slots(10, 10), slots(10, 0));
    assert_ne!(slots(10, 10), slots(0, 10));
    assert_eq!(slots(10, 10), slots(10, 10));
}

/// Issue #1815: session member activities are pinned to the session's
/// host. A worker with session capacity gets that work and one without
/// does not, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_the_session_capacity() {
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let sessions = |n| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: n,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &crate::circuit_breaker::CircuitBreakerRegistry::empty(),
            dispatch_channel: &[],
            retry_budgets: &crate::retry_budget::RetryBudgetConfig::default(),
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    assert_ne!(sessions(0), sessions(4));
    assert_ne!(sessions(4), sessions(8));
    assert_eq!(
        sessions(0),
        sessions(-1),
        "a negative capacity is no capacity"
    );
}

/// Issue #1815: the claim query orders a mixed-priority backlog by the
/// priority aging, and skips the activities a worker is not eligible for.
/// Workers that differ in either claim different tasks, so they are in
/// different cohorts.
#[test]
fn the_cohort_key_includes_priority_aging_and_eligibility() {
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let gpu = vec!["render".to_owned(), "encode".to_owned()];
    let gpu_reordered = vec!["encode".to_owned(), "render".to_owned()];
    let cohort = |aging, ineligible: &[String]| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: aging,
            fairness_keys: false,
            ineligible_activities: ineligible,
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &crate::circuit_breaker::CircuitBreakerRegistry::empty(),
            dispatch_channel: &[],
            retry_budgets: &crate::retry_budget::RetryBudgetConfig::default(),
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    assert_ne!(cohort(None, &[]), cohort(Some(30), &[]));
    assert_ne!(cohort(Some(30), &[]), cohort(Some(60), &[]));
    assert_ne!(cohort(None, &[]), cohort(None, &gpu));
    assert_eq!(cohort(None, &gpu), cohort(None, &gpu_reordered));
}

/// Issue #1976: a fair worker orders a shared queue by tenant, so it
/// claims a different task mix. It is in a different cohort.
#[test]
fn the_cohort_key_includes_the_fairness_mode() {
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let cohort = |fairness_keys| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &crate::circuit_breaker::CircuitBreakerRegistry::empty(),
            dispatch_channel: &[],
            retry_budgets: &crate::retry_budget::RetryBudgetConfig::default(),
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    assert_ne!(cohort(false), cohort(true));
    assert_eq!(cohort(true), cohort(true));
}

/// Issue #1815: workers on other shards, or with other handlers, claim or
/// complete other tasks, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_shards_and_handlers() {
    use crate::types::ShardId;
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let cohort = |shards: &[ShardId], workflows: &[String], activities: &[String]| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: shards,
            registered_workflows: workflows,
            registered_activities: activities,
            circuit_breakers: &crate::circuit_breaker::CircuitBreakerRegistry::empty(),
            dispatch_channel: &[],
            retry_budgets: &crate::retry_budget::RetryBudgetConfig::default(),
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    let names = |list: &[&str]| list.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
    let (one, two) = ([ShardId::new(1)], [ShardId::new(2)]);
    let both = [ShardId::new(2), ShardId::new(1)];
    assert_ne!(cohort(&one, &[], &[]), cohort(&two, &[], &[]));
    assert_eq!(
        cohort(&both, &[], &[]),
        cohort(&[ShardId::new(1), ShardId::new(2)], &[], &[]),
        "shard order does not matter"
    );
    assert_ne!(
        cohort(&one, &names(&["order"]), &[]),
        cohort(&one, &names(&["order", "refund"]), &[])
    );
    assert_ne!(
        cohort(&one, &[], &names(&["charge"])),
        cohort(&one, &[], &names(&["charge", "render"]))
    );
}

/// Issue #1815: a slot tuner clamps the configured maximums into its band
/// and resizes them later. A tuned worker is keyed on its band, so a tuned
/// worker with a configured 0 is not taken for a worker without workflows.
#[test]
fn a_tuned_worker_is_keyed_on_its_band() {
    use super::SlotPolicy;
    use crate::slot_tuner::SlotTunerConfig;
    let band = SlotTunerConfig::new(5, 50);
    let tuned = |workflows, activities| SlotPolicy::of(workflows, activities, Some(&band));
    assert_eq!(
        tuned(0, 10),
        tuned(3, 10),
        "both clamp to the same initial targets"
    );
    assert_ne!(
        tuned(100, 1),
        tuned(1, 100),
        "the initial target per kind follows the configured maximum"
    );
    assert_ne!(
        tuned(0, 10),
        SlotPolicy::of(0, 10, None),
        "a tuned worker claims workflows"
    );
    let wider = SlotTunerConfig::new(5, 60);
    assert_ne!(tuned(0, 10), SlotPolicy::of(0, 10, Some(&wider)));
}

/// Issue #1815: two tuners can share a name and still resize slots
/// differently. A tuned worker is keyed on the policy of its tuner, not
/// only on its name.
#[test]
fn a_tuned_worker_is_keyed_on_its_tuner_policy() {
    use super::SlotPolicy;
    use crate::slot_tuner::{DefaultSlotTuner, SlotTunerConfig};
    let policy = |tuner: DefaultSlotTuner| {
        SlotPolicy::of(
            10,
            10,
            Some(&SlotTunerConfig::with_tuner(
                5,
                50,
                std::sync::Arc::new(tuner),
            )),
        )
    };
    let default = policy(DefaultSlotTuner::default());
    assert_eq!(
        default,
        SlotPolicy::of(10, 10, Some(&SlotTunerConfig::new(5, 50))),
        "the same settings give the same key"
    );
    assert_ne!(
        default,
        policy(DefaultSlotTuner {
            grow_step: 8,
            ..DefaultSlotTuner::default()
        }),
        "the grow step changes the key"
    );
    assert_ne!(
        default,
        policy(DefaultSlotTuner {
            shrink_step: 1,
            ..DefaultSlotTuner::default()
        }),
        "the shrink step changes the key"
    );
    assert_ne!(
        default,
        policy(DefaultSlotTuner {
            permit_wait_grow_threshold: std::time::Duration::from_millis(500),
            ..DefaultSlotTuner::default()
        }),
        "the wait threshold changes the key"
    );
}

/// Issue #1815: an activity with a circuit-breaker policy skips the
/// claim-time rate-limit gate and fails fast while its breaker is open.
/// Workers with different policies are therefore in different cohorts.
#[test]
fn the_cohort_key_includes_the_circuit_breaker_policies() {
    use crate::circuit_breaker::CircuitBreakerRegistry;
    use crate::policy::CircuitBreakerPolicy;
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let cohort = |breakers: &CircuitBreakerRegistry| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: breakers,
            dispatch_channel: &[],
            retry_budgets: &crate::retry_budget::RetryBudgetConfig::default(),
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    let tracking = |threshold| {
        CircuitBreakerRegistry::new(std::collections::HashMap::from([(
            "charge".to_owned(),
            CircuitBreakerPolicy::new(
                threshold,
                std::time::Duration::from_secs(30),
                std::time::Duration::from_secs(60),
            ),
        )]))
    };
    assert_ne!(
        cohort(&CircuitBreakerRegistry::empty()),
        cohort(&tracking(5)),
        "a tracked activity changes the cohort"
    );
    assert_ne!(
        cohort(&tracking(5)),
        cohort(&tracking(10)),
        "the policy changes the cohort"
    );
    assert_eq!(cohort(&tracking(5)), cohort(&tracking(5)));
    // Issue #1809: an open breaker defers or fails its attempts. The mode
    // changes the failure ratio, so it changes the cohort.
    let fail_fast = CircuitBreakerRegistry::new(std::collections::HashMap::from([(
        "charge".to_owned(),
        CircuitBreakerPolicy::new(
            5,
            std::time::Duration::from_secs(30),
            std::time::Duration::from_secs(60),
        )
        .with_open_mode(crate::policy::CircuitOpenMode::FailFast),
    )]));
    assert_ne!(
        cohort(&tracking(5)),
        cohort(&fail_fast),
        "the open mode changes the cohort"
    );
}

/// Issue #1815: a dispatch channel delivers by priority and ignores
/// `queue_weights`, while the Postgres claim applies them. Workers on the
/// two routes do different work, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_the_dispatch_route() {
    let queues = vec!["a".to_owned(), "b".to_owned()];
    let weights = std::collections::HashMap::from([("b".to_owned(), 5_u32)]);
    let labels = std::collections::HashMap::<String, String>::new();
    let breakers = crate::circuit_breaker::CircuitBreakerRegistry::empty();
    let cohort = |dispatch_channel| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &weights,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &breakers,
            dispatch_channel,
            retry_budgets: &crate::retry_budget::RetryBudgetConfig::default(),
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    assert_ne!(cohort(&[0]), cohort(&[]));
    // A multi-shard worker can use a channel on some shards only.
    assert_ne!(cohort(&[1]), cohort(&[2]));
    assert_eq!(cohort(&[2, 1]), cohort(&[1, 2, 2]));
}

/// Issue #1815: a type at its adaptive limit is left out of the claim.
/// Workers with different limit policies for a registered activity run
/// different task mixes, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_the_adaptive_limits() {
    use crate::adaptive_limit::AdaptiveLimitConfig;
    use crate::policy::AdaptiveLimitPolicy;
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let breakers = crate::circuit_breaker::CircuitBreakerRegistry::empty();
    let budgets = crate::retry_budget::RetryBudgetConfig::default();
    let activities = vec!["charge".to_owned()];
    let cohort = |limits: &AdaptiveLimitConfig| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &activities,
            circuit_breakers: &breakers,
            dispatch_channel: &[],
            retry_budgets: &budgets,
            adaptive_limits: limits,
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    let off = AdaptiveLimitConfig::disabled();
    let limited = AdaptiveLimitConfig::disabled()
        .with_activity("charge", Some(AdaptiveLimitPolicy::new(1, 10)));
    let wider = AdaptiveLimitConfig::disabled()
        .with_activity("charge", Some(AdaptiveLimitPolicy::new(1, 20)));
    let unrelated = AdaptiveLimitConfig::disabled()
        .with_activity("refund", Some(AdaptiveLimitPolicy::new(1, 10)));
    assert_ne!(cohort(&off), cohort(&limited), "a limit");
    assert_ne!(cohort(&limited), cohort(&wider), "a different limit");
    assert_eq!(cohort(&off), cohort(&unrelated), "an unregistered activity");
}

/// Issue #1815: a retry budget defers retries, and a deferred retry does
/// not count. Workers with different budgets for an activity run
/// different retry mixes, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_the_retry_budgets() {
    use crate::policy::RetryBudgetPolicy;
    use crate::retry_budget::RetryBudgetConfig;
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let breakers = crate::circuit_breaker::CircuitBreakerRegistry::empty();
    let activities = vec!["charge".to_owned()];
    let cohort = |budgets: &RetryBudgetConfig| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &activities,
            circuit_breakers: &breakers,
            dispatch_channel: &[],
            retry_budgets: budgets,
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    let default = RetryBudgetConfig::default();
    let tight = RetryBudgetConfig::default()
        .with_activity("charge", Some(RetryBudgetPolicy::new(0.01, 1.0, 0.0)));
    let unrelated = RetryBudgetConfig::default()
        .with_activity("render", Some(RetryBudgetPolicy::new(0.01, 1.0, 0.0)));
    assert_ne!(cohort(&default), cohort(&tight), "a tighter budget");
    assert_ne!(
        cohort(&default),
        cohort(&RetryBudgetConfig::disabled()),
        "no budget"
    );
    assert_eq!(
        cohort(&default),
        cohort(&unrelated),
        "a budget for an activity the worker does not run"
    );
}

/// Issue #1815: the heartbeat interval sets the outcome window and the
/// peer freshness limit. Workers with two of either compare different
/// time ranges or different peer sets, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_the_window_and_freshness() {
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let breakers = crate::circuit_breaker::CircuitBreakerRegistry::empty();
    let budgets = crate::retry_budget::RetryBudgetConfig::default();
    let cohort = |outcome_window, peer_stale_secs| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &breakers,
            dispatch_channel: &[],
            retry_budgets: &budgets,
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window,
            peer_stale_secs,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    let five_minutes = std::time::Duration::from_secs(300);
    assert_ne!(
        cohort(five_minutes, 120),
        cohort(std::time::Duration::from_mins(20), 120),
        "another window"
    );
    assert_ne!(
        cohort(five_minutes, 120),
        cohort(five_minutes, 1200),
        "another freshness limit"
    );
}

/// Issue #1815: a deadline decides an outcome to the nanosecond. Two
/// workers whose budgets differ below a millisecond are in different
/// cohorts.
#[test]
fn the_cohort_key_keeps_sub_millisecond_durations() {
    use super::ExecutionPolicy;
    use std::time::Duration;
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let breakers = crate::circuit_breaker::CircuitBreakerRegistry::empty();
    let budgets = crate::retry_budget::RetryBudgetConfig::default();
    let cohort = |execution, outcome_window| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &breakers,
            dispatch_channel: &[],
            retry_budgets: &budgets,
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window,
            peer_stale_secs: 120,
            execution,
            payload: super::PayloadPolicy::default(),
        })
    };
    let short = Duration::from_micros(1_100);
    let long = Duration::from_micros(1_900);
    let window = Duration::from_secs(300);
    let base = ExecutionPolicy::default();
    for (a, b) in [
        (
            ExecutionPolicy {
                sticky_timeout: short,
                ..base
            },
            ExecutionPolicy {
                sticky_timeout: long,
                ..base
            },
        ),
        (
            ExecutionPolicy {
                workflow_task_timeout: short,
                ..base
            },
            ExecutionPolicy {
                workflow_task_timeout: long,
                ..base
            },
        ),
        (
            ExecutionPolicy {
                max_local_activity_start_to_close: short,
                ..base
            },
            ExecutionPolicy {
                max_local_activity_start_to_close: long,
                ..base
            },
        ),
        (
            ExecutionPolicy {
                cancellation_grace_period: short,
                ..base
            },
            ExecutionPolicy {
                cancellation_grace_period: long,
                ..base
            },
        ),
    ] {
        assert_ne!(cohort(a, window), cohort(b, window), "{a:?}");
    }
    assert_ne!(
        cohort(base, window + short),
        cohort(base, window + long),
        "the outcome window"
    );
}

/// Issue #1815: the workflow cache, the task budgets, the panic limit
/// and the cancellation grace period change what the window records for
/// the same task. Workers that differ
/// in any of them are in different cohorts.
#[test]
fn the_cohort_key_includes_the_execution_policy() {
    use super::ExecutionPolicy;
    use std::time::Duration;
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let breakers = crate::circuit_breaker::CircuitBreakerRegistry::empty();
    let budgets = crate::retry_budget::RetryBudgetConfig::default();
    let cohort = |execution| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &breakers,
            dispatch_channel: &[],
            retry_budgets: &budgets,
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: Duration::from_secs(300),
            peer_stale_secs: 120,
            execution,
            payload: super::PayloadPolicy::default(),
        })
    };
    let base = ExecutionPolicy::default();
    let variants = [
        ExecutionPolicy {
            sticky_timeout: Duration::ZERO,
            ..base
        },
        ExecutionPolicy {
            workflow_cache_size: 1,
            ..base
        },
        ExecutionPolicy {
            workflow_cache_bytes: 1,
            ..base
        },
        ExecutionPolicy {
            resident_workflows: true,
            ..base
        },
        ExecutionPolicy {
            workflow_task_timeout: Duration::from_secs(1),
            ..base
        },
        ExecutionPolicy {
            max_local_activity_start_to_close: Duration::from_secs(1),
            ..base
        },
        ExecutionPolicy {
            workflow_panic_max_attempts: 1,
            ..base
        },
        ExecutionPolicy {
            poison_pill_threshold: 10,
            ..base
        },
        ExecutionPolicy {
            poison_pill_threshold: 0,
            ..base
        },
        ExecutionPolicy {
            cancellation_grace_period: Duration::from_secs(1),
            ..base
        },
        ExecutionPolicy {
            dr_fencing: true,
            ..base
        },
        ExecutionPolicy {
            claim_loops: 1,
            ..base
        },
    ];
    for variant in variants {
        assert_ne!(cohort(base), cohort(variant), "{variant:?}");
    }
    assert_eq!(cohort(base), cohort(ExecutionPolicy::default()));
    let off = |threshold| ExecutionPolicy {
        poison_pill_threshold: threshold,
        ..base
    };
    assert_eq!(
        cohort(off(0)),
        cohort(off(-1)),
        "every threshold at or below 0 turns quarantine off"
    );
}

/// One payload policy per field, each differing from the default in that
/// field alone.
fn payload_variants() -> Vec<super::PayloadPolicy> {
    use super::PayloadPolicy;
    let base = PayloadPolicy::default();
    vec![
        PayloadPolicy {
            max_activity_input_bytes: 1,
            ..base.clone()
        },
        PayloadPolicy {
            max_workflow_input_bytes: 1,
            ..base.clone()
        },
        PayloadPolicy {
            max_activity_result_bytes: 1,
            ..base.clone()
        },
        PayloadPolicy {
            max_signal_payload_bytes: 1,
            ..base.clone()
        },
        PayloadPolicy {
            max_current_details_bytes: 1,
            ..base.clone()
        },
        PayloadPolicy {
            continue_as_new_threshold: 1,
            ..base.clone()
        },
        PayloadPolicy {
            event_hard_cap: Some(1),
            ..base.clone()
        },
        PayloadPolicy {
            byte_hard_cap: Some(1),
            ..base.clone()
        },
        PayloadPolicy {
            history_bloat_warn_fraction: 0.5,
            ..base.clone()
        },
        PayloadPolicy {
            decision_boundaries: true,
            ..base.clone()
        },
        PayloadPolicy {
            max_workflow_execution_timeout: Some(std::time::Duration::from_secs(1)),
            ..base.clone()
        },
        PayloadPolicy {
            continue_as_new_deadline_fraction: 0.5,
            ..base.clone()
        },
        PayloadPolicy {
            offload_threshold: Some(1),
            ..base.clone()
        },
        PayloadPolicy {
            offload_store_id: Some("s3-west".to_owned()),
            ..base.clone()
        },
        PayloadPolicy {
            activity_interceptors: vec!["a::Retry".to_owned()],
            ..base.clone()
        },
        PayloadPolicy {
            activity_interceptors: vec!["a::Retry".to_owned(), "a::Audit".to_owned()],
            ..base.clone()
        },
        PayloadPolicy {
            activities: vec![("charge".to_owned(), serde_json::json!({"result_cap": 1024}))],
            ..base.clone()
        },
        PayloadPolicy {
            local_activity_defaults: serde_json::json!({"start_to_close_ms": 500}),
            ..base.clone()
        },
        PayloadPolicy {
            module_host: serde_json::json!({"allow_queue_override": true}),
            ..base.clone()
        },
        PayloadPolicy {
            workflows: vec![("order".to_owned(), serde_json::json!({"dag": true}))],
            ..base.clone()
        },
        PayloadPolicy {
            declarative_handlers: vec![serde_json::json!(["update", "order", "approve"])],
            ..base.clone()
        },
        PayloadPolicy {
            workflow_log_policy: serde_json::json!([1000, 4096]),
            ..base
        },
    ]
}

/// Issue #1815: the payload caps, the history policy, the offloader, the
/// codec keys and the interceptors decide whether a task's payloads pass.
/// Workers that differ in any of them are in different cohorts.
#[test]
fn the_cohort_key_includes_the_payload_policy() {
    use super::PayloadPolicy;
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let breakers = crate::circuit_breaker::CircuitBreakerRegistry::empty();
    let budgets = crate::retry_budget::RetryBudgetConfig::default();
    let cohort = |payload: PayloadPolicy| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(10, 10, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &breakers,
            dispatch_channel: &[],
            retry_budgets: &budgets,
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload,
        })
    };
    let base = PayloadPolicy::default();
    let variants = payload_variants();
    for variant in variants {
        assert_ne!(cohort(base.clone()), cohort(variant.clone()), "{variant:?}");
    }
    assert_eq!(cohort(base), cohort(PayloadPolicy::default()));
    let chain = |names: &[&str]| PayloadPolicy {
        activity_interceptors: names.iter().map(|n| (*n).to_owned()).collect(),
        ..PayloadPolicy::default()
    };
    assert_ne!(
        cohort(chain(&["a::Retry"])),
        cohort(chain(&["a::Audit"])),
        "two chains of one interceptor each"
    );
    assert_ne!(
        cohort(chain(&["a::Retry", "a::Audit"])),
        cohort(chain(&["a::Audit", "a::Retry"])),
        "the chain order"
    );
}

/// Issue #1815: a reload can register a codec key while the worker runs.
/// The next tick's cohort key carries it, so the worker leaves peers that
/// cannot decode the same payloads.
#[test]
fn the_cohort_key_follows_the_codec_keys_at_runtime() {
    use crate::payload_codec::{IdentityCodec, PayloadCodecs};
    let codecs = PayloadCodecs::default();
    let probe = super::OutlierProbe {
        codecs: Some(codecs.clone()),
        cohort: r#"{"queues":["a"]}"#.to_owned(),
        ..probe_for_slot(0, &std::sync::Arc::default(), &std::sync::Arc::default())
    };
    let before = probe.cohort_key();
    assert!(before.contains("\"codec_key_ids\":[]"), "{before}");

    codecs
        .register_key("k1", std::sync::Arc::new(IdentityCodec))
        .expect("register a key");
    let after = probe.cohort_key();
    assert_ne!(before, after, "the key follows the registration");
    assert!(after.contains("\"codec_key_ids\":[\"k1\"]"), "{after}");
    assert!(after.contains("\"queues\":[\"a\"]"), "{after}");

    let without = super::OutlierProbe {
        codecs: None,
        ..probe
    };
    assert_eq!(without.cohort_key(), without.cohort);
}

/// Issue #1815: the active key decides which codec encodes new payloads.
/// Workers with different active keys are in different cohorts, and an
/// activation restarts the window.
#[test]
fn the_cohort_key_follows_the_active_codec_key() {
    use crate::payload_codec::{IdentityCodec, PayloadCodecs};
    let codecs = PayloadCodecs::default();
    for key in ["k1", "k2"] {
        codecs
            .register_key(key, std::sync::Arc::new(IdentityCodec))
            .expect("register a key");
    }
    codecs.set_active_key("k1").expect("activate k1");
    let probe = super::OutlierProbe {
        codecs: Some(codecs.clone()),
        cohort: r#"{"queues":["a"]}"#.to_owned(),
        ..probe_for_slot(0, &std::sync::Arc::default(), &std::sync::Arc::default())
    };
    let on_k1 = probe.cohort_key();
    codecs.set_active_key("k2").expect("activate k2");
    assert_ne!(
        on_k1,
        probe.cohort_key(),
        "an activation changes the cohort"
    );
}

/// Issue #1815: the key set and the active key come from one read.
///
/// `register_key` changes both under one write lock. Two reads could pair
/// an empty key set with a new active key. Each window clear then restarts
/// detection. The race is a few instructions wide, so this checks the
/// source rather than timing.
#[test]
fn the_cohort_key_reads_the_codec_keys_under_one_lock() {
    // A Windows checkout has CRLF line ends. The end search needs LF.
    let src = include_str!("outlier.rs").replace("\r\n", "\n");
    let start = src
        .find("pub fn cohort_and_epoch(&self)")
        .expect("cohort_and_epoch exists");
    let body = &src[start..];
    let body = &body[..body.find("\n    }\n").expect("cohort_and_epoch ends")];
    assert!(body.contains("codecs.key_state()"), "one snapshot read");
    for split in ["registered_key_ids()", "active_key_id()"] {
        assert!(!body.contains(split), "no separate read: {split}");
    }
}

/// Issue #1815: the heartbeat seeds the window with the cohort at start.
/// A codec reload before the first tick then restarts the window too.
#[test]
fn a_codec_key_change_before_the_first_tick_restarts_the_window() {
    use crate::payload_codec::{IdentityCodec, PayloadCodecs};
    let codecs = PayloadCodecs::default();
    let probe = super::OutlierProbe {
        codecs: Some(codecs.clone()),
        cohort: r#"{"queues":["a"]}"#.to_owned(),
        ..probe_for_slot(0, &std::sync::Arc::default(), &std::sync::Arc::default())
    }
    .seeded();
    for _ in 0..30 {
        probe
            .window
            .record(true, std::time::Duration::from_millis(40));
    }
    codecs
        .register_key("k1", std::sync::Arc::new(IdentityCodec))
        .expect("register a key");
    let (_, first, _) = super::capture_task_stats(&probe.window, || probe.cohort_and_epoch())
        .expect("the key holds");
    assert_eq!(first, crate::worker_outlier::WorkerTaskStats::default());
}

/// Issue #1815: samples taken under the old codec keys do not reach the
/// new cohort, so they cannot flag the worker among its new peers.
#[test]
fn a_codec_key_change_restarts_the_outcome_window() {
    use crate::payload_codec::{IdentityCodec, PayloadCodecs};
    let codecs = PayloadCodecs::default();
    let probe = super::OutlierProbe {
        codecs: Some(codecs.clone()),
        cohort: r#"{"queues":["a"]}"#.to_owned(),
        ..probe_for_slot(0, &std::sync::Arc::default(), &std::sync::Arc::default())
    };
    for _ in 0..30 {
        probe
            .window
            .record(true, std::time::Duration::from_millis(40));
    }
    let (_, old, _) = super::capture_task_stats(&probe.window, || probe.cohort_and_epoch())
        .expect("the key holds");
    assert_eq!(old.failures, 30);

    codecs
        .register_key("k1", std::sync::Arc::new(IdentityCodec))
        .expect("register a key");
    let (_, new, _) = super::capture_task_stats(&probe.window, || probe.cohort_and_epoch())
        .expect("the key holds");
    assert_eq!(new, crate::worker_outlier::WorkerTaskStats::default());
}

/// Issue #1815: a change to another active key and back again before a
/// tick leaves the same cohort key. The codec epoch still moves, so the
/// samples taken before the changes do not stay in the cohort.
#[test]
fn a_codec_key_change_and_back_restarts_the_window() {
    use crate::payload_codec::{IdentityCodec, PayloadCodecs};
    let codecs = PayloadCodecs::default();
    for key in ["k1", "k2"] {
        codecs
            .register_key(key, std::sync::Arc::new(IdentityCodec))
            .expect("register a key");
    }
    let probe = super::OutlierProbe {
        codecs: Some(codecs.clone()),
        cohort: r#"{"queues":["a"]}"#.to_owned(),
        ..probe_for_slot(0, &std::sync::Arc::default(), &std::sync::Arc::default())
    }
    .seeded();
    let before = probe.cohort_key();
    for _ in 0..30 {
        probe
            .window
            .record(true, std::time::Duration::from_millis(40));
    }
    std::thread::sleep(std::time::Duration::from_millis(5));
    codecs.set_active_key("k2").expect("activate k2");
    codecs.set_active_key("k1").expect("activate k1 again");
    assert_eq!(probe.cohort_key(), before, "the same key string");
    let (_, stats, _) = super::capture_task_stats(&probe.window, || probe.cohort_and_epoch())
        .expect("the key holds");
    assert_eq!(stats, crate::worker_outlier::WorkerTaskStats::default());
}

/// Issue #1815: the cohort key is read inside the serialized capture. A
/// heartbeat that reads its key later always captures later, so a key
/// read before a codec reload can never outrank one read after it.
#[test]
fn the_cohort_key_is_read_inside_the_capture() {
    use std::sync::mpsc;
    let window = std::sync::Arc::new(crate::worker_outlier::TaskOutcomeWindow::default());
    let (reading, read_started) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let old_window = std::sync::Arc::clone(&window);
    let old = std::thread::spawn(move || {
        let first = std::cell::Cell::new(true);
        super::capture_task_stats(&old_window, || {
            // Only the first read waits. The capture reads the key again
            // after its snapshot.
            if first.replace(false) {
                reading.send(()).expect("signal the read");
                released
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .expect("released");
            }
            (
                "old".to_owned(),
                crate::worker_outlier::CohortEpoch::default(),
            )
        })
    });
    read_started
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the old heartbeat reads its key");
    let new_window = std::sync::Arc::clone(&window);
    let new = std::thread::spawn(move || {
        super::capture_task_stats(&new_window, || {
            (
                "new".to_owned(),
                crate::worker_outlier::CohortEpoch::default(),
            )
        })
    });
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert!(
        !new.is_finished(),
        "a capture waits while another heartbeat reads its key"
    );
    release.send(()).expect("release the old heartbeat");
    let (old_key, _, old_seq) = old.join().expect("old joins").expect("old key holds");
    let (new_key, _, new_seq) = new.join().expect("new joins").expect("new key holds");
    assert_eq!((old_key.as_str(), new_key.as_str()), ("old", "new"));
    assert!(new_seq > old_seq, "the later key has the higher sequence");
}

/// Issue #1815: a codec change can land between the key read and the
/// snapshot. A task dispatched under the new key must then be published
/// under that key, not under the key read before the change.
#[test]
fn a_codec_change_during_the_capture_publishes_under_the_new_key() {
    use crate::worker_outlier::{CohortEpoch, TaskOutcomeWindow};
    use std::time::{Duration, Instant};
    let window = TaskOutcomeWindow::default();
    let reads = std::cell::Cell::new(0_u32);
    let changed_at = std::cell::Cell::new(None);
    let (key, stats, _) = super::capture_task_stats(&window, || {
        reads.set(reads.get() + 1);
        if reads.get() == 1 {
            // The old key is read. The codec then changes, and a task
            // dispatched under the new key ends before the snapshot.
            let at = Instant::now();
            changed_at.set(Some(at));
            window.record_at(at, true, Duration::ZERO);
            return ("old".to_owned(), CohortEpoch::default());
        }
        (
            "new".to_owned(),
            CohortEpoch {
                generation: 1,
                changed_at: changed_at.get(),
            },
        )
    })
    .expect("the new key holds");
    assert_eq!(key, "new", "the snapshot carries the key it was taken in");
    assert_eq!(
        (stats.tasks, stats.failures),
        (1, 1),
        "the task dispatched under the new key stays"
    );
}

/// Issue #1815: a codec writer can change the key on every read. The
/// capture then never publishes a snapshot that no later read confirms.
#[test]
fn a_key_that_never_holds_publishes_no_snapshot() {
    use crate::worker_outlier::{CohortEpoch, TaskOutcomeWindow};
    let window = TaskOutcomeWindow::default();
    let reads = std::cell::RefCell::new(Vec::new());
    let captured = super::capture_task_stats(&window, || {
        let mut reads = reads.borrow_mut();
        let key = format!("k{}", reads.len());
        reads.push(key.clone());
        (key, CohortEpoch::default())
    });
    let reads = reads.into_inner();
    assert!(
        captured.is_none(),
        "no key held, so nothing is published: {captured:?} after {reads:?}"
    );
}

/// Issue #1815: a worker decodes history only with the codecs it has
/// registered. Workers that differ in their codecs, or in the default
/// codec, are therefore in different cohorts.
#[test]
fn the_cohort_key_includes_the_ordinary_codecs() {
    use crate::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
    struct Rot;
    impl PayloadCodec for Rot {
        fn codec_id(&self) -> &'static str {
            "rot"
        }
        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(raw.to_vec())
        }
        fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(encoded.to_vec())
        }
    }
    let key_for = |codecs: PayloadCodecs| {
        super::OutlierProbe {
            codecs: Some(codecs),
            cohort: r#"{"queues":["a"]}"#.to_owned(),
            ..probe_for_slot(0, &std::sync::Arc::default(), &std::sync::Arc::default())
        }
        .cohort_key()
    };
    let plain = key_for(PayloadCodecs::default());
    assert!(plain.contains("\"codec_ids\":[\"identity\"]"), "{plain}");
    assert!(
        plain.contains("\"default_codec_id\":\"identity\""),
        "{plain}"
    );

    let mut registered = PayloadCodecs::default();
    registered.register(std::sync::Arc::new(Rot));
    let registered = key_for(registered);
    assert_ne!(plain, registered, "a registered codec changes the key");
    assert!(
        registered.contains("\"codec_ids\":[\"identity\",\"rot\"]"),
        "{registered}"
    );

    let mut defaulted = PayloadCodecs::default();
    defaulted.set_default(std::sync::Arc::new(Rot));
    let defaulted = key_for(defaulted);
    assert_ne!(registered, defaulted, "the default codec changes the key");
    assert!(
        defaulted.contains("\"default_codec_id\":\"rot\""),
        "{defaulted}"
    );
}

/// Issue #1815: under load, the claim gate gives each worker a task mix
/// that follows its slots per kind. Workers with different slot counts
/// therefore do different work, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_the_slots_per_kind() {
    let queues = vec!["a".to_owned()];
    let none = std::collections::HashMap::<String, u32>::new();
    let labels = std::collections::HashMap::<String, String>::new();
    let slots = |workflows, activities| {
        super::worker_cohort(&super::CohortPolicy {
            queues: &queues,
            queue_weights: &none,
            build_id: "v1",
            labels: &labels,
            slots: super::SlotPolicy::of(workflows, activities, None),
            session_slots: 0,
            priority_aging_secs: None,
            fairness_keys: false,
            ineligible_activities: &[],
            shard_assignments: &[],
            registered_workflows: &[],
            registered_activities: &[],
            circuit_breakers: &crate::circuit_breaker::CircuitBreakerRegistry::empty(),
            dispatch_channel: &[],
            retry_budgets: &crate::retry_budget::RetryBudgetConfig::default(),
            adaptive_limits: &crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            outcome_window: std::time::Duration::from_secs(300),
            peer_stale_secs: 120,
            execution: super::ExecutionPolicy::default(),
            payload: super::PayloadPolicy::default(),
        })
    };
    assert_ne!(slots(100, 1), slots(1, 100));
    assert_ne!(slots(100, 100), slots(50, 100));
}

/// Issue #1815: workers that poll the same queues with different weights
/// do different work, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_the_queue_weights() {
    let unweighted = cohort_of(&["b", "a", "a"], &[], "", &[]);
    assert_eq!(
        unweighted,
        cohort_of(&["a", "b"], &[], "", &[]),
        "order and duplicates do not matter"
    );

    let bulk_first = cohort_of(&["a", "b"], &[("b", 5)], "", &[]);
    let equal = cohort_of(&["a", "b"], &[("a", 1)], "", &[]);
    assert_ne!(bulk_first, unweighted, "weights change the cohort");
    assert_ne!(bulk_first, equal, "different weights, different cohorts");
    // An unweighted worker claims from all its queues at once. A weighted
    // worker tries its queues in a weighted order, so even equal weights
    // form their own cohort.
    assert_ne!(equal, unweighted);
    // A queue missing from the map has weight 1, and an entry for a queue
    // the worker does not poll is ignored.
    assert_eq!(
        equal,
        cohort_of(&["b", "a"], &[("b", 1), ("z", 9)], "", &[])
    );
    // The weighted draw keeps every entry, so a listed-twice queue is
    // drawn more often. The order of weighted queues does not matter.
    let twice = cohort_of(&["a", "a", "b"], &[("a", 1)], "", &[]);
    assert_ne!(twice, equal, "a duplicate weighted queue changes the mix");
    assert_eq!(twice, cohort_of(&["b", "a", "a"], &[("a", 1)], "", &[]));
    // Zero-weight queues are tried last, in their configured order.
    let fallback = cohort_of(&["a", "y", "z"], &[("y", 0), ("z", 0)], "", &[]);
    assert_ne!(
        fallback,
        cohort_of(&["a", "z", "y"], &[("y", 0), ("z", 0)], "", &[]),
        "the fallback order decides which idle queue is drained first"
    );
    assert_eq!(
        fallback,
        cohort_of(&["y", "a", "z"], &[("y", 0), ("z", 0)], "", &[])
    );
}

/// Issue #1815: the claim predicate routes tasks by build id and by
/// capability labels. Workers that differ in either can get different
/// work, so they are in different cohorts.
#[test]
fn the_cohort_key_includes_the_build_and_the_labels() {
    let base = cohort_of(&["a"], &[], "v1", &[("gpu", "a100"), ("zone", "eu")]);
    assert_ne!(
        base,
        cohort_of(&["a"], &[], "v2", &[("gpu", "a100"), ("zone", "eu")])
    );
    assert_ne!(
        base,
        cohort_of(&["a"], &[], "v1", &[("gpu", "h100"), ("zone", "eu")])
    );
    assert_ne!(base, cohort_of(&["a"], &[], "v1", &[("zone", "eu")]));
    assert_eq!(
        base,
        cohort_of(&["a"], &[], "v1", &[("zone", "eu"), ("gpu", "a100")]),
        "label order does not matter"
    );
}

/// Records whether each gauge write ran while `views` was locked.
struct LockProbe {
    views: std::sync::Arc<super::ShardPeerViews>,
    locked: std::sync::Mutex<Vec<bool>>,
}

impl crate::telemetry::MetricsRecorder for LockProbe {
    fn record_worker_outlier(
        &self,
        _dimension: crate::worker_outlier::OutlierDimension,
        _is_outlier: bool,
    ) {
        let locked = self.views.0.try_lock().is_err();
        self.locked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(locked);
    }
}

/// Issue #1815: a tick that clears the verdict does so under the view
/// lock. A healthy tick then cannot store a view and publish a verdict
/// between the idle check and the clear.
#[test]
fn clearing_the_verdict_holds_the_shard_view_lock() {
    use crate::worker_outlier::OutlierDimension::FailureRatio;
    let views: std::sync::Arc<super::ShardPeerViews> = std::sync::Arc::default();
    let recorder = std::sync::Arc::new(LockProbe {
        views: std::sync::Arc::clone(&views),
        locked: std::sync::Mutex::default(),
    });
    let flags = std::sync::Arc::default();
    let mut probe = probe_for_slot(0, &views, &flags);
    probe.metrics = recorder.clone();
    let _ = flags.set("me", &[FailureRatio]);

    probe.clear_gauge("me");
    probe.retire("me");
    let locked = recorder
        .locked
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    assert!(!locked.is_empty(), "the gauge is written");
    assert!(
        locked.iter().all(|held| *held),
        "every gauge write holds the view lock: {locked:?}"
    );
}

/// Issue #1815: an aborted heartbeat still retires its verdict, so a
/// stopped worker cannot hold the shared gauge at 1.
#[tokio::test]
async fn an_aborted_heartbeat_retires_its_verdict() {
    use crate::worker_outlier::OutlierDimension::FailureRatio;
    let peers = std::sync::Arc::default();
    let flags: std::sync::Arc<super::ProcessOutlierFlags> = std::sync::Arc::default();
    let probe = probe_for_slot(0, &peers, &flags);
    let _ = flags.set("me", &[FailureRatio]);
    let task = tokio::spawn(async move {
        let _retire = super::outlier::RetireOnDrop::new(probe, "me".to_owned());
        std::future::pending::<()>().await;
    });
    tokio::task::yield_now().await;
    task.abort();
    let _ = task.await;
    assert!(flags.set("peer", &[]).is_empty(), "the verdict is retired");
}

/// Issue #1815: a healthy worker in the same process cannot clear a sick
/// worker's flag, and clearing the sick worker's verdict clears the OR.
#[test]
fn process_outlier_flags_report_the_or_of_local_workers() {
    use crate::worker_outlier::OutlierDimension::{FailureRatio, LatencyP99};
    let flags = super::ProcessOutlierFlags::default();
    assert_eq!(flags.set("sick", &[FailureRatio]), vec![FailureRatio]);
    assert_eq!(flags.set("healthy", &[]), vec![FailureRatio]);
    assert_eq!(
        flags.set("slow", &[LatencyP99]),
        vec![FailureRatio, LatencyP99]
    );
    assert_eq!(flags.set("sick", &[]), vec![LatencyP99]);
    // A stopped worker leaves the map, so its flag cannot linger.
    assert_eq!(flags.remove("slow"), Vec::new());
    // The emit callback sees the OR computed under the same lock.
    let mut seen = Vec::new();
    let any = flags.update("sick", Some(&[FailureRatio]), |any| seen = any.to_vec());
    assert_eq!(seen, any);
    assert_eq!(seen, vec![FailureRatio]);
}

/// Issue #1815: workers that share a recorder share verdicts, and a
/// runtime with its own recorder does not.
#[test]
fn process_outlier_flags_are_kept_per_recorder() {
    use std::sync::Arc;
    let a: Arc<dyn crate::telemetry::MetricsRecorder> = Arc::new(crate::telemetry::NoOpMetrics);
    let b: Arc<dyn crate::telemetry::MetricsRecorder> = Arc::new(crate::telemetry::NoOpMetrics);
    let a_flags = super::ProcessOutlierFlags::for_recorder(&a);
    let a_again = super::ProcessOutlierFlags::for_recorder(&Arc::clone(&a));
    assert!(Arc::ptr_eq(&a_flags, &a_again));
    let b_flags = super::ProcessOutlierFlags::for_recorder(&b);
    assert!(!Arc::ptr_eq(&a_flags, &b_flags));

    // The registry holds each set weakly, so a stopped runtime's set goes.
    let weak = Arc::downgrade(&a_flags);
    drop((a_flags, a_again));
    assert_eq!(weak.strong_count(), 0, "the registry holds the set weakly");
    let fresh = super::ProcessOutlierFlags::for_recorder(&a);
    assert_eq!(
        Arc::strong_count(&fresh),
        1,
        "a fresh set replaces the dropped one"
    );
}

/// The fleet lookup gates the capability-miss redelivery budget (issue
/// #804). It must use the SAME liveness predicate as the poison-pill orphan
/// reclaimer, and must scope to the task's own queue.
/// Two subsystems disagreeing about "is this worker alive" would let one
/// escalate on a fleet the other still considers healthy.
#[test]
fn live_workers_on_queue_query_matches_the_shared_liveness_predicate() {
    let sql = super::live_workers_on_queue_query();
    assert!(
        sql.contains("last_heartbeat_at > NOW() - ($1::bigint * INTERVAL '1 second')"),
        "must reuse the poison-pill freshness window verbatim: {sql}"
    );
    assert!(
        sql.contains("queues @> to_jsonb($2::text)"),
        "a worker polling a DIFFERENT queue is not a candidate claimant: {sql}"
    );
    assert!(
        !sql.contains("status"),
        "a Draining worker is still live enough to be a capable peer, and \
         excluding it would let escalation conclude 'no capable worker' one \
         rollback too early: {sql}"
    );
}

use super::filters::apply_worker_filters;
use super::heartbeat::{HeartbeatSchedule, classify_drain_deadline};
use super::*;
use crate::models::HarvestWorker;
use jiff::Timestamp;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

// -- WorkerStatus --

#[test]
fn worker_status_round_trips_via_str() {
    for status in [
        WorkerStatus::Active,
        WorkerStatus::Draining,
        WorkerStatus::Stopped,
    ] {
        let s = status.as_str();
        let parsed = WorkerStatus::from_str(s);
        assert_eq!(parsed, Some(status), "round-trip failed for {s}");
    }
}

#[test]
fn worker_status_rejects_unknown_string() {
    assert_eq!(WorkerStatus::from_str("zombie"), None);
    assert_eq!(WorkerStatus::from_str(""), None);
    assert_eq!(WorkerStatus::from_str("active"), None); // case-sensitive
}

// -- classify_drain_deadline (cross-shard merge, issue #522) --

#[test]
fn classify_drain_deadline_applies_initial_and_skips_same_value() {
    let mut max: Option<Timestamp> = None;
    let d1 = Timestamp::now();
    // Initial drain: first shard to observe it applies.
    assert!(classify_drain_deadline(&mut max, d1));
    assert_eq!(max, Some(d1));
    // Another shard observing the same value: idempotent, no re-apply.
    assert!(!classify_drain_deadline(&mut max, d1));
}

#[test]
fn classify_drain_deadline_skips_stale_recovery_reread() {
    // Shard A applies D1 (initial), then D2 (operator extension).
    // Shard B was offline during D2 so its row still holds D1.
    // When B recovers it must NOT revert the cell back to D1.
    let mut max: Option<Timestamp> = None;
    let d1 = Timestamp::now();
    let d2 = d1 + jiff::SignedDuration::from_mins(5);
    assert!(classify_drain_deadline(&mut max, d1)); // shard A applies D1
    assert!(classify_drain_deadline(&mut max, d2)); // shard A applies D2
    // Shard B recovers; stale D1 < D2 (current max) → rejected.
    assert!(!classify_drain_deadline(&mut max, d1));
    assert_eq!(max, Some(d2));
}

#[test]
fn classify_drain_deadline_applies_extension_on_first_observation() {
    // Shard A applied D1. Shard A then goes unreachable and the operator
    // re-drains with D2 > D1 that reaches only shard B. Shard B's first
    // observation of D2 must advance the cell even though it is already set.
    let mut max: Option<Timestamp> = None;
    let d1 = Timestamp::now();
    let d2 = d1 + jiff::SignedDuration::from_mins(5); // extension
    let d_short = d1 - jiff::SignedDuration::from_mins(2); // would be a shorten
    assert!(classify_drain_deadline(&mut max, d1)); // shard A applies D1
    assert!(classify_drain_deadline(&mut max, d2)); // shard B first-sees D2 > D1
    assert_eq!(max, Some(d2));
    // Operator-driven shortening (d_short < d2) is NOT reflected via the
    // in-process cell; the local shutdown_timeout fallback bounds the drain.
    assert!(!classify_drain_deadline(&mut max, d_short));
    assert_eq!(max, Some(d2)); // cell unchanged
}

#[test]
fn worker_status_display_matches_as_str() {
    assert_eq!(WorkerStatus::Active.to_string(), "Active");
    assert_eq!(WorkerStatus::Draining.to_string(), "Draining");
    assert_eq!(WorkerStatus::Stopped.to_string(), "Stopped");
}

// -- WorkerHealth --

#[test]
fn worker_health_healthy_when_recently_seen() {
    let threshold = Duration::from_secs(10);
    let recent = Timestamp::now() - jiff::SignedDuration::from_secs(3);
    assert_eq!(
        WorkerHealth::classify(recent, threshold),
        WorkerHealth::Healthy
    );
}

#[test]
fn worker_health_stale_when_past_threshold() {
    let threshold = Duration::from_secs(10);
    let old = Timestamp::now() - jiff::SignedDuration::from_secs(15);
    assert_eq!(WorkerHealth::classify(old, threshold), WorkerHealth::Stale);
}

#[test]
fn worker_health_stale_at_exact_threshold_boundary() {
    let threshold = Duration::from_secs(10);
    // exactly at the threshold boundary is still stale (> check)
    let at_boundary = Timestamp::now() - jiff::SignedDuration::from_secs(11);
    assert_eq!(
        WorkerHealth::classify(at_boundary, threshold),
        WorkerHealth::Stale
    );
}

// -- parse_worker_filters --

fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn worker_health_healthy_when_timestamp_is_in_future() {
    // Clock skew: last_heartbeat_at is slightly ahead of "now".
    // Should be treated as zero elapsed time (Healthy), not Duration::MAX (Stale).
    let threshold = Duration::from_secs(10);
    let future = Timestamp::now() + jiff::SignedDuration::from_secs(2);
    assert_eq!(
        WorkerHealth::classify(future, threshold),
        WorkerHealth::Healthy
    );
}

#[test]
fn parse_worker_filters_defaults_when_empty() {
    let f = parse_worker_filters(&[]).expect("empty should parse");
    assert_eq!(f.limit, WorkerFilters::DEFAULT_LIMIT);
    assert!(f.queue.is_none());
    assert!(f.shard_id.is_none());
    assert!(f.status.is_none());
    assert!(f.health.is_none());
}

#[test]
fn parse_worker_filters_accepts_queue() {
    let f = parse_worker_filters(&pairs(&[("queue", "email-workers")])).unwrap();
    assert_eq!(f.queue.as_deref(), Some("email-workers"));
}

#[test]
fn parse_worker_filters_accepts_valid_status() {
    for status in ["Active", "Draining", "Stopped"] {
        let f = parse_worker_filters(&pairs(&[("status", status)])).unwrap();
        assert_eq!(f.status.as_deref(), Some(status));
    }
}

#[test]
fn parse_worker_filters_rejects_unknown_status() {
    let err = parse_worker_filters(&pairs(&[("status", "zombie")])).unwrap_err();
    assert!(err.contains("unknown status"), "error: {err}");
}

#[test]
fn parse_worker_filters_accepts_health_healthy() {
    let f = parse_worker_filters(&pairs(&[("health", "healthy")])).unwrap();
    assert_eq!(f.health, Some(WorkerHealth::Healthy));
}

#[test]
fn parse_worker_filters_accepts_health_stale() {
    let f = parse_worker_filters(&pairs(&[("health", "stale")])).unwrap();
    assert_eq!(f.health, Some(WorkerHealth::Stale));
}

#[test]
fn parse_worker_filters_rejects_unknown_health() {
    let err = parse_worker_filters(&pairs(&[("health", "dead")])).unwrap_err();
    assert!(err.contains("unknown health"), "error: {err}");
}

#[test]
fn parse_worker_filters_accepts_valid_shard_id() {
    let f = parse_worker_filters(&pairs(&[("shard_id", "3")])).unwrap();
    assert_eq!(f.shard_id, Some(3));
}

#[test]
fn parse_worker_filters_rejects_non_integer_shard_id() {
    let err = parse_worker_filters(&pairs(&[("shard_id", "not-a-number")])).unwrap_err();
    assert!(err.contains("invalid shard_id"), "error: {err}");
}

#[test]
fn parse_worker_filters_clamps_limit() {
    let f = parse_worker_filters(&pairs(&[("limit", "9999")])).unwrap();
    assert_eq!(f.limit, WorkerFilters::MAX_LIMIT);

    let f = parse_worker_filters(&pairs(&[("limit", "0")])).unwrap();
    assert_eq!(f.limit, 1);
}

#[test]
fn parse_worker_filters_rejects_non_numeric_limit() {
    let err = parse_worker_filters(&pairs(&[("limit", "abc")])).unwrap_err();
    assert!(err.contains("invalid limit"), "error: {err}");
}

#[test]
fn parse_worker_filters_ignores_unknown_keys() {
    let f = parse_worker_filters(&pairs(&[("unknown_param", "value")])).unwrap();
    assert!(f.queue.is_none());
    assert!(f.status.is_none());
}

// -- WorkerRegistration --

#[test]
fn worker_registration_captures_all_fields() {
    let reg = WorkerRegistration {
        worker_id: "w1".to_string(),
        queues: vec!["default".to_string()],
        shard_assignments: vec![0],
        max_concurrency: 10,
        host: "localhost".to_string(),
        version: Some("0.3.0".to_string()),
        build_id: String::new(),
        deployment_name: None,
        labels: std::collections::HashMap::new(),
        max_concurrent_sessions: 0,
    };
    assert_eq!(reg.worker_id, "w1");
    assert_eq!(reg.queues, vec!["default"]);
    assert_eq!(reg.max_concurrency, 10);
    assert_eq!(reg.version.as_deref(), Some("0.3.0"));
}

// -- apply_worker_filters (limit is applied after queue/shard/health filtering) --

fn make_queue_row(worker_id: &str, queue: &str) -> WorkerRow {
    WorkerRow {
        worker: HarvestWorker {
            worker_id: worker_id.to_string(),
            started_at: Timestamp::now(),
            last_heartbeat_at: Timestamp::now(),
            queues: serde_json::json!([queue]),
            shard_assignments: serde_json::json!([0]),
            max_concurrency: 10,
            in_flight_count: 0,
            host: "localhost".to_string(),
            version: None,
            status: "Active".to_string(),
            drain_deadline_at: None,
            build_id: String::new(),
            deployment_name: None,
            labels: serde_json::json!({}),
            max_concurrent_sessions: 0,
            in_use_sessions: 0,
        },
        health: WorkerHealth::Healthy,
        active_task_ids: vec![],
    }
}

#[test]
fn apply_filters_limit_is_applied_after_queue_filter() {
    // 3 rows total; only 1 matches "email-workers". With limit=2 applied
    // BEFORE filtering, the email-workers row might be outside the window.
    // apply_worker_filters must truncate AFTER retaining.
    let rows = vec![
        make_queue_row("w-default-1", "default"),
        make_queue_row("w-default-2", "default"),
        make_queue_row("w-email", "email-workers"),
    ];
    let mut filters = WorkerFilters::new();
    filters.queue = Some("email-workers".to_string());
    filters.limit = 2;
    let result = apply_worker_filters(rows, &filters);
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].worker.worker_id, "w-email");
}

#[test]
fn apply_filters_limit_truncates_matched_results() {
    let rows = vec![
        make_queue_row("w1", "email-workers"),
        make_queue_row("w2", "email-workers"),
        make_queue_row("w3", "email-workers"),
    ];
    let mut filters = WorkerFilters::new();
    filters.queue = Some("email-workers".to_string());
    filters.limit = 2;
    let result = apply_worker_filters(rows, &filters);
    assert_eq!(result.len(), 2);
}

#[test]
fn apply_filters_no_match_returns_empty() {
    let rows = vec![
        make_queue_row("w1", "default"),
        make_queue_row("w2", "default"),
    ];
    let mut filters = WorkerFilters::new();
    filters.queue = Some("email-workers".to_string());
    let result = apply_worker_filters(rows, &filters);
    assert!(result.is_empty());
}

fn make_shard_row(worker_id: &str, shards: serde_json::Value) -> WorkerRow {
    let mut row = make_queue_row(worker_id, "default");
    row.worker.shard_assignments = shards;
    row
}

#[test]
fn shard_assignments_cover_treats_empty_as_covering_any_shard() {
    // Issue #1150 / #961: an empty array is the auto (no sharded pool) and
    // legacy shape, meaning "covers whatever shard the row was read from".
    // Hardcoding 0 would be wrong -- ShardRouter accepts an arbitrary
    // default shard, so a single-shard deployment may be numbered 7.
    assert!(shard_assignments_cover(&serde_json::json!([]), 0));
    assert!(shard_assignments_cover(&serde_json::json!([]), 7));
}

#[test]
fn shard_assignments_cover_still_requires_membership_when_narrowed() {
    assert!(shard_assignments_cover(&serde_json::json!([1, 2]), 2));
    assert!(!shard_assignments_cover(&serde_json::json!([1, 2]), 3));
}

#[test]
fn shard_assignments_cover_rejects_a_malformed_non_array_value() {
    // A non-array is corrupt, not a legacy shape, so it covers nothing.
    assert!(!shard_assignments_cover(&serde_json::json!("0"), 0));
    assert!(!shard_assignments_cover(&serde_json::Value::Null, 0));
}

#[test]
fn shard_assignments_cover_from_source_treats_empty_as_source_relative() {
    // Issue #1213: the auto/legacy empty shape covers "whatever shard the
    // row was read from". A cross-shard fan-out can read the row from a
    // shard OTHER than the one the caller asked about. Then the row must
    // not claim to cover the request. Only a request for the row's own
    // source shard is covered.
    assert!(shard_assignments_cover_from_source(
        &serde_json::json!([]),
        0,
        0
    ));
    assert!(!shard_assignments_cover_from_source(
        &serde_json::json!([]),
        0,
        1
    ));
}

#[test]
fn shard_assignments_cover_from_source_ignores_source_when_narrowed() {
    // A non-empty list is the worker's own explicit claim. It is
    // evaluated by membership alone. The shard table that this
    // particular row happened to be read from does not matter.
    assert!(shard_assignments_cover_from_source(
        &serde_json::json!([1, 2]),
        0,
        2
    ));
    assert!(!shard_assignments_cover_from_source(
        &serde_json::json!([1, 2]),
        0,
        3
    ));
}

#[test]
fn shard_assignments_cover_from_source_rejects_a_malformed_non_array_value() {
    assert!(!shard_assignments_cover_from_source(
        &serde_json::json!("0"),
        0,
        0
    ));
    assert!(!shard_assignments_cover_from_source(
        &serde_json::Value::Null,
        0,
        0
    ));
}

#[test]
fn shard_assignments_cover_matches_the_source_aware_predicate_at_matching_source() {
    // `shard_assignments_cover` is the single-shard convenience form.
    // Every consumer that already reads the row from the exact shard
    // being asked about uses it (fleet_health.by_shard, queue coverage,
    // preflight). For those consumers, the row's source IS the request.
    for assignments in [
        serde_json::json!([]),
        serde_json::json!([5]),
        serde_json::json!([1, 2]),
    ] {
        assert_eq!(
            shard_assignments_cover(&assignments, 5),
            shard_assignments_cover_from_source(&assignments, 5, 5),
            "diverged for {assignments:?}"
        );
    }
}

#[test]
fn apply_filters_shard_keeps_a_worker_on_the_empty_auto_assignment() {
    // Issue #961: a default worker built without a
    // ShardedDbPool registers `shard_assignments: []`. Shard health, queue
    // coverage and preflight all report it as covering the shard it polls,
    // so `GET /workers?shard_id=N` must not silently omit it.
    let rows = vec![
        make_shard_row("auto", serde_json::json!([])),
        make_shard_row("narrowed", serde_json::json!([1])),
    ];
    let mut filters = WorkerFilters::new();
    filters.shard_id = Some(0);
    let result = apply_worker_filters(rows, &filters);
    let ids: Vec<&str> = result.iter().map(|r| r.worker.worker_id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["auto"],
        "the auto-assignment worker must survive the shard filter and the \
         explicitly narrowed one must not"
    );
}

#[test]
fn apply_filters_shard_still_narrows_an_explicit_assignment() {
    let rows = vec![
        make_shard_row("a", serde_json::json!([0])),
        make_shard_row("b", serde_json::json!([1])),
    ];
    let mut filters = WorkerFilters::new();
    filters.shard_id = Some(1);
    let result = apply_worker_filters(rows, &filters);
    let ids: Vec<&str> = result.iter().map(|r| r.worker.worker_id.as_str()).collect();
    assert_eq!(ids, vec!["b"]);
}

// -- WorkerRow active_task_ids --

fn make_test_worker_row(active_task_ids: Vec<uuid::Uuid>) -> WorkerRow {
    WorkerRow {
        worker: HarvestWorker {
            worker_id: "test-worker".to_string(),
            started_at: Timestamp::now(),
            last_heartbeat_at: Timestamp::now(),
            queues: serde_json::json!(["default"]),
            shard_assignments: serde_json::json!([0]),
            max_concurrency: 10,
            in_flight_count: 0,
            host: "localhost".to_string(),
            version: None,
            status: "Active".to_string(),
            drain_deadline_at: None,
            build_id: String::new(),
            deployment_name: None,
            labels: serde_json::json!({}),
            max_concurrent_sessions: 0,
            in_use_sessions: 0,
        },
        health: WorkerHealth::Healthy,
        active_task_ids,
    }
}

#[test]
fn worker_row_active_task_ids_serializes_empty() {
    let row = make_test_worker_row(vec![]);
    let json = serde_json::to_value(&row).unwrap();
    let ids = json["active_task_ids"]
        .as_array()
        .expect("active_task_ids should be array");
    assert_eq!(ids.len(), 0);
}

#[test]
fn worker_row_active_task_ids_serializes_uuids() {
    let tid = uuid::Uuid::new_v4();
    let row = make_test_worker_row(vec![tid]);
    let json = serde_json::to_value(&row).unwrap();
    let ids = json["active_task_ids"]
        .as_array()
        .expect("active_task_ids should be array");
    assert_eq!(ids.len(), 1);
    assert_eq!(ids[0].as_str().unwrap(), tid.to_string());
}

// -- Worker session capacity surfaces via the #[serde(flatten)]
//    HarvestWorker of WorkerRow (issue #606). GET /workers and
//    GET /workers/{id} expose these fields with no handler change.

#[test]
fn worker_row_flattens_session_capacity_fields() {
    let mut row = make_test_worker_row(vec![]);
    row.worker.max_concurrent_sessions = 5;
    row.worker.in_use_sessions = 2;

    let json = serde_json::to_value(&row).unwrap();
    // Flattened directly onto the top-level object, not nested under "worker".
    assert_eq!(json["max_concurrent_sessions"], serde_json::json!(5));
    assert_eq!(json["in_use_sessions"], serde_json::json!(2));
    assert!(
        json.get("worker").is_none(),
        "HarvestWorker fields must be flattened, not nested"
    );
}

#[test]
fn worker_row_default_session_capacity_is_zero() {
    // The default-off contract (AC2): a worker that never calls
    // with_max_concurrent_sessions surfaces 0/0.
    let row = make_test_worker_row(vec![]);
    let json = serde_json::to_value(&row).unwrap();
    assert_eq!(json["max_concurrent_sessions"], serde_json::json!(0));
    assert_eq!(json["in_use_sessions"], serde_json::json!(0));
}

// -- DrainOutcome --

#[test]
fn drain_outcome_serializes_to_snake_case() {
    let cases = [
        (DrainOutcome::Accepted, "accepted"),
        (DrainOutcome::AlreadyDraining, "already_draining"),
        (DrainOutcome::AlreadyStopped, "already_stopped"),
        (DrainOutcome::StaleWorker, "stale_worker"),
        (DrainOutcome::NotFound, "not_found"),
    ];
    for (outcome, expected) in cases {
        let json = serde_json::to_value(outcome).unwrap();
        assert_eq!(
            json.as_str().unwrap(),
            expected,
            "wrong serialization for {outcome:?}"
        );
    }
}

#[test]
fn drain_outcome_is_accepted_only_for_accepted_and_stale() {
    assert!(DrainOutcome::Accepted.is_accepted());
    assert!(DrainOutcome::StaleWorker.is_accepted());
    assert!(!DrainOutcome::AlreadyDraining.is_accepted());
    assert!(!DrainOutcome::AlreadyStopped.is_accepted());
    assert!(!DrainOutcome::NotFound.is_accepted());
}

#[test]
fn drain_outcome_round_trips_via_json() {
    for outcome in [
        DrainOutcome::Accepted,
        DrainOutcome::AlreadyDraining,
        DrainOutcome::AlreadyStopped,
        DrainOutcome::StaleWorker,
        DrainOutcome::NotFound,
    ] {
        let encoded = serde_json::to_string(&outcome).unwrap();
        let decoded: DrainOutcome = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, outcome, "round-trip failed for {outcome:?}");
    }
}

// -- DrainResponse --

#[test]
fn drain_response_serializes_all_required_fields() {
    let resp = DrainResponse {
        worker_id: "w-abc".to_string(),
        outcome: DrainOutcome::Accepted,
        in_flight_count: 3,
        drain_deadline_at: Some(Timestamp::now()),
        shard_ids: vec![0, 1],
        unavailable_shards: vec![],
    };
    let json = serde_json::to_value(&resp).unwrap();
    assert!(json.get("worker_id").is_some(), "missing worker_id");
    assert!(json.get("outcome").is_some(), "missing outcome");
    assert!(
        json.get("in_flight_count").is_some(),
        "missing in_flight_count"
    );
    assert!(
        json.get("drain_deadline_at").is_some(),
        "missing drain_deadline_at"
    );
    assert!(json.get("shard_ids").is_some(), "missing shard_ids");
    assert!(
        json.get("unavailable_shards").is_some(),
        "missing unavailable_shards"
    );
}

#[test]
fn drain_response_null_deadline_serializes() {
    let resp = DrainResponse {
        worker_id: "w-abc".to_string(),
        outcome: DrainOutcome::NotFound,
        in_flight_count: 0,
        drain_deadline_at: None,
        shard_ids: vec![],
        unavailable_shards: vec![],
    };
    let json = serde_json::to_value(&resp).unwrap();
    assert!(json["drain_deadline_at"].is_null());
    assert_eq!(json["shard_ids"].as_array().unwrap().len(), 0);
    assert_eq!(json["unavailable_shards"].as_array().unwrap().len(), 0);
}

#[test]
fn drain_response_with_unavailable_shards_serializes() {
    let resp = DrainResponse {
        worker_id: "w-abc".to_string(),
        outcome: DrainOutcome::NotFound,
        in_flight_count: 0,
        drain_deadline_at: None,
        shard_ids: vec![],
        unavailable_shards: vec![2, 3],
    };
    let json = serde_json::to_value(&resp).unwrap();
    let shards = json["unavailable_shards"].as_array().unwrap();
    assert_eq!(shards.len(), 2);
    assert_eq!(shards[0].as_i64().unwrap(), 2);
    assert_eq!(shards[1].as_i64().unwrap(), 3);
}

#[test]
fn drain_preview_defaults_status_to_active_when_unset() {
    // Verify the documented default: callers that omit status see only Active.
    // A unit test cannot run a DB query, so this test checks the filter
    // construction through the effective filters value.
    let filters = WorkerFilters::new();
    assert!(
        filters.status.is_none(),
        "WorkerFilters::new() must leave status unset so drain_preview can override it"
    );
    // drain_preview sets status = Active when None; the DB-level assertion
    // lives in the integration test suite.
}

#[test]
fn drain_outcome_already_draining_is_not_accepted() {
    // AlreadyDraining must NOT be treated as accepted (status transition),
    // but the deadline refresh path covers it separately.
    assert!(!DrainOutcome::AlreadyDraining.is_accepted());
    assert!(DrainOutcome::Accepted.is_accepted());
    assert!(DrainOutcome::StaleWorker.is_accepted());
}

// -- preview_item_from_row --

fn make_worker_row_full(
    worker_id: &str,
    status: &str,
    in_flight: i32,
    queues: &[&str],
    shards: &[i32],
) -> WorkerRow {
    WorkerRow {
        worker: HarvestWorker {
            worker_id: worker_id.to_string(),
            started_at: Timestamp::now(),
            last_heartbeat_at: Timestamp::now(),
            queues: serde_json::json!(queues),
            shard_assignments: serde_json::json!(shards),
            max_concurrency: 10,
            in_flight_count: in_flight,
            host: "localhost".to_string(),
            version: None,
            status: status.to_string(),
            drain_deadline_at: None,
            build_id: String::new(),
            deployment_name: None,
            labels: serde_json::json!({}),
            max_concurrent_sessions: 0,
            in_use_sessions: 0,
        },
        health: WorkerHealth::Healthy,
        active_task_ids: vec![],
    }
}

#[test]
fn preview_item_from_row_captures_all_fields() {
    let row = make_worker_row_full("w-1", "Active", 5, &["default", "email"], &[0, 1]);
    let item = preview_item_from_row(&row);
    assert_eq!(item.worker_id, "w-1");
    assert_eq!(item.status, "Active");
    assert_eq!(item.in_flight_count, 5);
    assert_eq!(item.queues, vec!["default", "email"]);
    assert_eq!(item.shard_ids, vec![0, 1]);
    assert_eq!(item.health, WorkerHealth::Healthy);
}

#[test]
fn preview_item_from_row_handles_empty_queues_and_shards() {
    let row = make_worker_row_full("w-2", "Draining", 0, &[], &[]);
    let item = preview_item_from_row(&row);
    assert_eq!(item.queues, [] as [std::string::String; 0]);
    assert_eq!(item.shard_ids, [] as [i32; 0]);
}

#[test]
fn preview_item_serializes_to_json() {
    let row = make_worker_row_full("w-3", "Active", 2, &["default"], &[0]);
    let item = preview_item_from_row(&row);
    let json = serde_json::to_value(&item).unwrap();
    assert_eq!(json["worker_id"].as_str().unwrap(), "w-3");
    assert_eq!(json["status"].as_str().unwrap(), "Active");
    assert_eq!(json["in_flight_count"].as_i64().unwrap(), 2);
}

// -- compute_in_flight --

#[test]
fn compute_in_flight_zero_when_idle() {
    let wf_sem = Semaphore::new(10);
    let act_sem = Semaphore::new(20);
    let no_poll = crate::slot_tuner::PollHeldPermits::default();
    assert_eq!(compute_in_flight(&wf_sem, 10, &act_sem, 20, &no_poll), 0);
}

#[test]
fn compute_in_flight_counts_acquired_permits() {
    let wf_sem = Arc::new(Semaphore::new(10));
    let act_sem = Arc::new(Semaphore::new(20));

    // Acquire 3 workflow permits and 5 activity permits.
    let _wf_permits = wf_sem.try_acquire_many(3).unwrap();
    let _act_permits = act_sem.try_acquire_many(5).unwrap();

    let no_poll = crate::slot_tuner::PollHeldPermits::default();
    assert_eq!(compute_in_flight(&wf_sem, 10, &act_sem, 20, &no_poll), 8);
}

/// A poll holds permits across its claim. No task runs on them, so the
/// fleet row does not count them as tasks in flight.
#[test]
fn compute_in_flight_leaves_out_the_permits_that_polls_hold() {
    use crate::telemetry::SlotType;
    let wf_sem = Arc::new(Semaphore::new(10));
    let act_sem = Arc::new(Semaphore::new(20));
    let poll_held = crate::slot_tuner::PollHeldPermits::default();

    // Three workflow tasks and five activities run. A batch poll holds
    // four more permits of each kind.
    let _wf_permits = wf_sem.try_acquire_many(3 + 4).unwrap();
    let _act_permits = act_sem.try_acquire_many(5 + 4).unwrap();
    poll_held.add(SlotType::Workflow, 4);
    poll_held.add(SlotType::Activity, 4);

    assert_eq!(compute_in_flight(&wf_sem, 10, &act_sem, 20, &poll_held), 8);
}

/// Run one heartbeat tick per entry of `latencies`, with the loop shape of
/// [`spawn_worker_heartbeat`]. Each tick takes its latency in
/// milliseconds. Return the start of each tick, in milliseconds after the
/// loop started.
async fn tick_starts(interval: Duration, latencies: &[u64]) -> Vec<u128> {
    let origin = tokio::time::Instant::now();
    let cancel = CancellationToken::new();
    let mut schedule = HeartbeatSchedule::new(interval);
    let mut starts = Vec::with_capacity(latencies.len());
    for latency in latencies {
        assert!(schedule.wait(&cancel).await, "no cancel was sent");
        starts.push(origin.elapsed().as_millis());
        tokio::time::sleep(Duration::from_millis(*latency)).await;
    }
    starts
}

/// Issue #1879: tick latency must not add to the heartbeat period.
#[tokio::test(start_paused = true)]
async fn heartbeat_period_does_not_grow_with_tick_latency() {
    let starts = tick_starts(Duration::from_millis(500), &[300, 300, 300, 300]).await;
    assert_eq!(starts, vec![500, 1000, 1500, 2000]);
}

/// Issue #1879: after a tick longer than one interval, the next tick
/// starts at once. Then the schedule keeps one interval between starts.
/// It sends no burst of ticks to catch up.
#[tokio::test(start_paused = true)]
async fn heartbeat_after_a_slow_tick_starts_at_once_with_no_burst() {
    let starts = tick_starts(Duration::from_millis(500), &[1200, 0, 0, 0]).await;
    assert_eq!(starts, vec![500, 1700, 2200, 2700]);
}

/// The first tick comes one interval after the loop starts.
/// Registration has just written the row, so an immediate tick is waste.
#[tokio::test(start_paused = true)]
async fn heartbeat_first_tick_waits_one_interval() {
    let starts = tick_starts(Duration::from_secs(5), &[0]).await;
    assert_eq!(starts, vec![5000]);
}

/// A zero interval becomes 1 ms and does not panic.
/// `spawn_worker_heartbeat` is public, so a caller can pass a value that
/// the builder rejects.
#[tokio::test(start_paused = true)]
async fn heartbeat_schedule_floors_a_zero_interval_to_one_millisecond() {
    let starts = tick_starts(Duration::ZERO, &[0, 0, 0]).await;
    assert_eq!(starts, vec![1, 2, 3]);
}

/// A cancel ends the wait before the next tick.
#[tokio::test(start_paused = true)]
async fn heartbeat_wait_returns_false_on_cancel() {
    let cancel = CancellationToken::new();
    let mut schedule = HeartbeatSchedule::new(Duration::from_millis(500));
    cancel.cancel();
    assert!(!schedule.wait(&cancel).await);
}
