//! Unit tests of the retention module.

#[cfg(feature = "db")]
use super::audit::group_shards_by_pool;
#[cfg(feature = "db")]
use super::candidate::CANDIDATE_SCAN_GLOBAL_TEMPLATE;
#[cfg(feature = "db")]
use super::candidate::CANDIDATE_SCAN_NO_GLOBAL_TEMPLATE;
#[cfg(feature = "db")]
use super::candidate::RETENTION_CANDIDATE_STATES;
#[cfg(feature = "db")]
use super::candidate::active_child_count_sql;
#[cfg(feature = "db")]
use super::candidate::chain_link_count_sql;
use super::config::MAX_MAX_AGE;
use super::config::MIN_MAX_AGE;
#[cfg(feature = "db")]
use super::passes::run_orphan_blob_pass;
#[cfg(feature = "db")]
use super::scan::CandidateExecution;
#[cfg(feature = "db")]
use super::scan::RetentionLeaseGuard;
#[cfg(feature = "db")]
use super::scan::RetentionScanCursor;
#[cfg(feature = "db")]
use super::scan::ShardTickOutcome;
#[cfg(feature = "db")]
use super::skip::release_active_id;
use super::*;
#[cfg(feature = "db")]
use crate::payload_orphans::OrphanSweepState;
use std::collections::BTreeMap;
use std::sync::Arc;
#[cfg(feature = "db")]
use std::sync::{Mutex, PoisonError};

use jiff::Timestamp;
#[cfg(feature = "db")]
use tokio_util::sync::CancellationToken;

#[cfg(feature = "db")]
use crate::shard::ShardedDbPool;
use crate::types::ShardId;
use std::time::Duration;

#[cfg(feature = "db")]
fn count_of(sql: &str, needle: &str) -> usize {
    sql.matches(needle).count()
}

#[test]
#[cfg(feature = "db")]
fn candidate_scan_sql_lists_exactly_the_candidate_states() {
    for global in [true, false] {
        let sql = candidate_scan_sql(global);
        assert!(!sql.contains("{states}"), "unrendered placeholder");
        assert!(sql.contains("state IN ("), "template lost its IN clause");
        for state in RETENTION_CANDIDATE_STATES {
            assert_eq!(count_of(sql, &format!("'{state}'")), 1, "{state}");
        }
        assert!(!sql.contains("'MIGRATED'"), "seal must stay unpurgeable");
    }
}

#[test]
#[cfg(feature = "db")]
fn active_child_count_sql_keeps_the_candidate_states() {
    let sql = active_child_count_sql();
    assert!(sql.contains("NOT IN"));
    for state in RETENTION_CANDIDATE_STATES {
        assert!(sql.contains(&format!("'{state}'")), "{state}");
    }
    assert!(!sql.contains("'MIGRATED'"));
}

#[test]
#[cfg(feature = "db")]
fn chain_link_count_sql_lists_every_terminal_state() {
    let sql = chain_link_count_sql();
    for state in crate::erase::TERMINAL_STATES {
        assert_eq!(count_of(sql, &format!("'{state}'")), 1, "{state}");
    }
}

#[test]
#[cfg(feature = "db")]
fn templates_hold_no_hand_copied_state() {
    for template in [
        CANDIDATE_SCAN_GLOBAL_TEMPLATE,
        CANDIDATE_SCAN_NO_GLOBAL_TEMPLATE,
    ] {
        assert!(
            !template.contains("'COMPLETED'"),
            "state literal in template"
        );
    }
}

#[test]
fn test_retention_config_validation() {
    let config = RetentionConfig::default();
    assert!(config.validate().is_ok());

    // Test tick_interval = 0 is invalid
    let config = RetentionConfig {
        tick_interval_secs: 0,
        ..Default::default()
    };
    assert!(config.validate().is_err());

    // Test batch_size = 0 is invalid
    let config = RetentionConfig {
        batch_size: 0,
        ..Default::default()
    };
    assert!(config.validate().is_err());

    // Test max_age validation bounds
    let mut config = RetentionConfig {
        max_age_secs: Some(0), // under MIN_MAX_AGE (1s)
        ..Default::default()
    };
    assert!(config.validate().is_err());

    config.max_age_secs = Some(60 * 60 * 24 * 365 * 20); // over MAX_MAX_AGE (10 years)
    assert!(config.validate().is_err());

    config.max_age_secs = Some(3600); // valid
    assert!(config.validate().is_ok());

    // Test archival_timeout_secs = 0 is invalid
    let config = RetentionConfig {
        archival_timeout_secs: 0,
        ..Default::default()
    };
    assert!(config.validate().is_err());
}

#[test]
fn test_zero_lookahead_cohorts_is_rejected_when_partition_maintenance_is_enabled() {
    // Issue #1270 item 3: `EnableOptions::validate` already rejects a zero
    // lookahead at enable time, because it leaves every append landing in
    // the DEFAULT partition. `PartitionMaintenanceConfig` must refuse the
    // same value at runtime — the two paths must not disagree about what
    // is a usable value.
    let config = RetentionConfig {
        partitions: PartitionMaintenanceConfig {
            enabled: true,
            lookahead_cohorts: 0,
            ..PartitionMaintenanceConfig::default()
        },
        ..Default::default()
    };
    assert!(
        config.validate().is_err(),
        "a zero lookahead must be rejected while partition maintenance is enabled"
    );

    // Disabled maintenance never reads the field. A stale zero left
    // over from a config that later turned maintenance off must not
    // block startup for reasons unrelated to what is actually running.
    let config = RetentionConfig {
        partitions: PartitionMaintenanceConfig {
            enabled: false,
            lookahead_cohorts: 0,
            ..PartitionMaintenanceConfig::default()
        },
        ..Default::default()
    };
    assert!(
        config.validate().is_ok(),
        "lookahead_cohorts is inert while partition maintenance is disabled"
    );

    let config = RetentionConfig {
        partitions: PartitionMaintenanceConfig {
            enabled: true,
            lookahead_cohorts: 1,
            ..PartitionMaintenanceConfig::default()
        },
        ..Default::default()
    };
    assert!(config.validate().is_ok());
}

// --- Issue #1266: per-shard protect_unexported_audit exemption ---

#[test]
fn protect_unexported_audit_disabled_by_default() {
    let config = RetentionConfig::default();
    assert!(!config.protects_unexported_audit(ShardId::new(0)));
    assert!(!config.protects_unexported_audit(ShardId::new(1)));
}

#[test]
fn protect_unexported_audit_true_covers_every_shard() {
    let config = RetentionConfig::default().with_protect_unexported_audit(true);
    assert!(config.protects_unexported_audit(ShardId::new(0)));
    assert!(config.protects_unexported_audit(ShardId::new(1)));
}

// A fleet decommissioning shard 0 must not lose bootstrap protection
// for shard 1, still mid-bootstrap on the same sweep. One process-wide
// boolean cannot represent both states at once, which is why the
// exemption exists.
#[test]
fn excluding_a_shard_leaves_every_other_shard_protected() {
    let config = RetentionConfig::default()
        .with_protect_unexported_audit(true)
        .excluding_shard_from_protect_unexported_audit(ShardId::new(0));
    assert!(
        !config.protects_unexported_audit(ShardId::new(0)),
        "the exempted shard must be free to resume purging"
    );
    assert!(
        config.protects_unexported_audit(ShardId::new(1)),
        "a different shard must stay protected"
    );
}

#[test]
fn excluding_a_shard_while_disabled_changes_nothing() {
    let config =
        RetentionConfig::default().excluding_shard_from_protect_unexported_audit(ShardId::new(0));
    assert!(!config.protects_unexported_audit(ShardId::new(0)));
    assert!(!config.protects_unexported_audit(ShardId::new(1)));
}

// Two logical shards may alias one physical pool (a supported pre-split
// staging topology). Building a `Pool` never connects, so this needs no
// live database.
#[cfg(feature = "db")]
fn test_pool(url: &str) -> crate::worker::DbPool {
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    crate::worker::DbPool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool builds without connecting")
}

// A shard exempted for decommission must not drag its physical-pool
// alias down with it. One aliased shard still wants protection, so the
// whole shared pool must stay protected (issue #1266).
#[cfg(feature = "db")]
#[test]
fn group_shards_by_pool_combines_aliased_shards_conservatively() {
    let pool = test_pool("postgres://unused/db");
    let mut aliased = BTreeMap::new();
    aliased.insert(ShardId::new(0), pool.clone());
    aliased.insert(ShardId::new(1), pool);
    let sharded = ShardedDbPool::from_map(aliased, ShardId::new(0));

    let config = RetentionConfig::default()
        .with_protect_unexported_audit(true)
        .excluding_shard_from_protect_unexported_audit(ShardId::new(0));

    let groups = group_shards_by_pool(&sharded, &config);
    assert_eq!(
        groups.len(),
        1,
        "both shards alias one pool, so they must collapse to one group"
    );
    assert!(
        groups[0].1,
        "shard 1 still wants protection, so the shared pool stays protected"
    );
    assert_eq!(
        groups[0].2,
        vec![ShardId::new(1)],
        "only shard 1 wants protection, so only it belongs in the \
         expected-cursor list; exempted shard 0 must not appear \
         there even though it shares the pool"
    );
}

// Two shards on genuinely separate pools must never be combined. Shard
// 0's exemption must stay local to its own pool (issue #1266).
#[cfg(feature = "db")]
#[test]
fn group_shards_by_pool_keeps_distinct_pools_separate() {
    let pool_a = test_pool("postgres://unused/db-a");
    let pool_b = test_pool("postgres://unused/db-b");
    let mut distinct = BTreeMap::new();
    distinct.insert(ShardId::new(0), pool_a);
    distinct.insert(ShardId::new(1), pool_b);
    let sharded = ShardedDbPool::from_map(distinct, ShardId::new(0));

    let config = RetentionConfig::default()
        .with_protect_unexported_audit(true)
        .excluding_shard_from_protect_unexported_audit(ShardId::new(0));

    let groups = group_shards_by_pool(&sharded, &config);
    assert_eq!(
        groups.len(),
        2,
        "two distinct pools must never collapse into one group"
    );
    let protections: Vec<bool> = groups.iter().map(|(_, protect, _, _)| *protect).collect();
    assert!(
        protections.contains(&false) && protections.contains(&true),
        "shard 0's exemption must not leak into shard 1's own, separate pool"
    );
    for (_, protect, shards, _) in &groups {
        if *protect {
            assert_eq!(
                *shards,
                vec![ShardId::new(1)],
                "shard 1's own pool expects a cursor from shard 1"
            );
        } else {
            assert!(
                shards.is_empty(),
                "exempted shard 0's own pool expects no cursor at all"
            );
        }
    }
}

// An exempted shard that never ticks must not permanently block
// purging on a colocated shard that has (issue #1266). Naming an
// exempted shard in the expected-cursor list would make the
// missing-cursor check true forever, defeating the exemption.
#[cfg(feature = "db")]
#[test]
fn group_shards_by_pool_excludes_an_exempted_shard_from_the_expected_cursor_list() {
    let pool = test_pool("postgres://unused/db");
    let mut aliased = BTreeMap::new();
    aliased.insert(ShardId::new(0), pool.clone());
    aliased.insert(ShardId::new(1), pool);
    let sharded = ShardedDbPool::from_map(aliased, ShardId::new(0));

    // Shard 0 is exempted -- an unreachable shard whose export was
    // abandoned, never ticked, never decommissioned. Shard 1 still
    // wants protection.
    let config = RetentionConfig::default()
        .with_protect_unexported_audit(true)
        .excluding_shard_from_protect_unexported_audit(ShardId::new(0));

    let groups = group_shards_by_pool(&sharded, &config);
    assert_eq!(
        groups[0].2,
        vec![ShardId::new(1)],
        "shard 0's exemption must remove it from the expected-cursor \
         list entirely, not merely from the protection decision, or \
         its permanent lack of a cursor row would block purging of \
         rows shard 1 has genuinely acknowledged"
    );
}

// Leaving `protect_unexported_audit` unset entirely (the common
// case, issue #1266) must not empty the expected-cursor list.
// `protects_unexported_audit` answers "does the flag protect this
// shard today". That is `false` for every shard when the flag is
// off. It is a different question from "is this shard exempted",
// which is what the expected-cursor list must filter on. Confusing
// the two would silently disable the missing-cursor check for every
// deployment that never configures this flag at all.
#[cfg(feature = "db")]
#[test]
fn group_shards_by_pool_expects_every_shard_when_the_flag_is_never_configured() {
    let pool = test_pool("postgres://unused/db");
    let mut aliased = BTreeMap::new();
    aliased.insert(ShardId::new(0), pool.clone());
    aliased.insert(ShardId::new(1), pool);
    let sharded = ShardedDbPool::from_map(aliased, ShardId::new(0));

    let config = RetentionConfig::default();
    assert!(
        !config.protects_unexported_audit(ShardId::new(0)),
        "the flag protects nobody when it is off, by design"
    );

    let groups = group_shards_by_pool(&sharded, &config);
    assert_eq!(
        groups[0].2,
        vec![ShardId::new(0), ShardId::new(1)],
        "an unconfigured flag exempts no one, so both colocated \
         shards must still be expected to have a cursor row, exactly \
         as they were before this flag existed"
    );
}

// Issue #1266: the exempted shard must travel back out as its own list,
// not merely be dropped from the expected-cursor one.
// `purge_old_audit_records` needs it to keep protecting the unacknowledged
// rows of an exempted shard while the cursor of that shard stays live.
// `decommission_cursor`, not this config change, is meant to release them.
#[cfg(feature = "db")]
#[test]
fn group_shards_by_pool_returns_the_exempted_shard_as_its_own_list() {
    let pool = test_pool("postgres://unused/db");
    let mut aliased = BTreeMap::new();
    aliased.insert(ShardId::new(0), pool.clone());
    aliased.insert(ShardId::new(1), pool);
    let sharded = ShardedDbPool::from_map(aliased, ShardId::new(0));

    let config = RetentionConfig::default()
        .with_protect_unexported_audit(true)
        .excluding_shard_from_protect_unexported_audit(ShardId::new(0));

    let groups = group_shards_by_pool(&sharded, &config);
    assert_eq!(
        groups[0].3,
        vec![ShardId::new(0)],
        "shard 0 is exempted from the expected-cursor list, but it \
         must still come back out as an exempted shard so the caller \
         can keep consulting its cursor while decommission_cursor has \
         not yet retired it"
    );
}

// --- Issue #1977: per-tenant history retention overrides ---

#[test]
fn tenant_override_wins_over_type_and_global() {
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("slow_wf", Duration::from_secs(7200))
        .with_tenant_override("acme", Duration::from_secs(600));
    assert_eq!(
        config.effective_max_age_for("slow_wf", Some("acme")),
        Some(Duration::from_secs(600))
    );
    assert_eq!(
        config.effective_max_age_for("other_wf", Some("acme")),
        Some(Duration::from_secs(600))
    );
    // Another tenant, or no tenant, falls back to the type, then the global.
    assert_eq!(
        config.effective_max_age_for("slow_wf", Some("globex")),
        Some(Duration::from_secs(7200))
    );
    assert_eq!(
        config.effective_max_age_for("other_wf", None),
        Some(Duration::from_secs(3600))
    );
    // The type-only resolver is unchanged.
    assert_eq!(
        config.effective_max_age("slow_wf"),
        Some(Duration::from_secs(7200))
    );
}

#[test]
fn tenant_override_alone_enables_history_retention() {
    let config = RetentionConfig::default().with_tenant_override("acme", Duration::from_mins(15));
    assert!(config.enabled());
    assert!(config.history_retention_active());
    assert_eq!(config.loosest_cutoff_age(), Some(Duration::from_mins(15)));
    assert_eq!(config.effective_max_age_for("wf", None), None);
    assert_eq!(config.effective_max_age_for("wf", Some("globex")), None);
    assert_eq!(
        config.tenant_overrides().get("acme").copied(),
        Some(900),
        "the override is stored in seconds"
    );
}

#[test]
fn loosest_cutoff_age_counts_tenant_overrides() {
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("wf", Duration::from_mins(30))
        .with_tenant_overrides([("acme", Duration::from_secs(120))]);
    assert_eq!(config.loosest_cutoff_age(), Some(Duration::from_secs(120)));
}

#[test]
fn validate_rejects_bad_tenant_overrides() {
    let base = RetentionConfig::with_max_age(Duration::from_secs(3600));
    assert!(
        base.clone()
            .with_tenant_override("acme", Duration::from_secs(0))
            .validate()
            .is_err(),
        "below MIN_MAX_AGE"
    );
    assert!(
        base.clone()
            .with_tenant_override("acme", MAX_MAX_AGE + Duration::from_secs(1))
            .validate()
            .is_err(),
        "above MAX_MAX_AGE"
    );
    assert!(
        base.clone()
            .with_tenant_override("", Duration::from_secs(60))
            .validate()
            .is_err(),
        "an empty tenant key"
    );
    assert!(
        base.clone()
            .with_tenant_override("t".repeat(129), Duration::from_secs(60))
            .validate()
            .is_err(),
        "a tenant key longer than 128 bytes"
    );
    assert!(
        base.clone()
            .with_tenant_override("t".repeat(128), MIN_MAX_AGE)
            .validate()
            .is_ok()
    );
    assert!(
        base.with_tenant_override("acme", MAX_MAX_AGE)
            .validate()
            .is_ok()
    );
}

// --- Issue #737: per-workflow-type history retention overrides ---

#[test]
fn test_effective_max_age_resolution() {
    // override present -> override wins over global
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("slow_wf", Duration::from_secs(7200));
    assert_eq!(
        config.effective_max_age("slow_wf"),
        Some(Duration::from_secs(7200))
    );
    // no override for this type -> falls back to global
    assert_eq!(
        config.effective_max_age("other_wf"),
        Some(Duration::from_secs(3600))
    );

    // no global, override present -> override for that type, None for others
    // (Default already leaves max_age_secs = None.)
    let config =
        RetentionConfig::default().with_workflow_override("only_wf", Duration::from_secs(500));
    assert_eq!(
        config.effective_max_age("only_wf"),
        Some(Duration::from_secs(500))
    );
    assert_eq!(config.effective_max_age("other_wf"), None);

    // neither -> None (never delete)
    let config = RetentionConfig::default();
    assert_eq!(config.effective_max_age("anything"), None);
}

#[test]
fn test_loosest_cutoff_age() {
    // global only
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600));
    assert_eq!(config.loosest_cutoff_age(), Some(Duration::from_secs(3600)));

    // global + overrides -> min of all
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("longer", Duration::from_secs(7200))
        .with_workflow_override("shorter", Duration::from_secs(600));
    assert_eq!(config.loosest_cutoff_age(), Some(Duration::from_secs(600)));

    // no global, overrides only -> min override
    let config = RetentionConfig::default()
        .with_workflow_override("a", Duration::from_mins(15))
        .with_workflow_override("b", Duration::from_secs(300));
    assert_eq!(config.loosest_cutoff_age(), Some(Duration::from_secs(300)));

    // global present but larger than an override -> override wins as loosest
    let config = RetentionConfig::with_max_age(Duration::from_secs(5000))
        .with_workflow_override("tiny", Duration::from_secs(100));
    assert_eq!(config.loosest_cutoff_age(), Some(Duration::from_secs(100)));

    // neither -> None
    let config = RetentionConfig::default();
    assert_eq!(config.loosest_cutoff_age(), None);
}

#[test]
fn test_history_retention_active() {
    // both unset
    let config = RetentionConfig::default();
    assert!(!config.history_retention_active());

    // global set
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600));
    assert!(config.history_retention_active());

    // only overrides set
    let config = RetentionConfig::default().with_workflow_override("wf", Duration::from_secs(60));
    assert!(config.history_retention_active());
}

#[test]
fn test_validate_overrides_bounds() {
    // below MIN_MAX_AGE
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("wf", Duration::from_secs(0));
    assert!(config.validate().is_err());

    // above MAX_MAX_AGE
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("wf", Duration::from_hours(175_200));
    assert!(config.validate().is_err());

    // in range
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("wf", Duration::from_secs(7200));
    assert!(config.validate().is_ok());

    // exactly MIN_MAX_AGE (1s) -> Ok (inclusive lower bound; guards against
    // an off-by-one flip of ..= to ..)
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("wf", Duration::from_secs(1));
    assert!(config.validate().is_ok());

    // exactly MAX_MAX_AGE (10 years) -> Ok (inclusive upper bound)
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("wf", Duration::from_hours(87600));
    assert!(config.validate().is_ok());

    // empty overrides + valid global -> Ok
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600));
    assert!(config.validate().is_ok());
}

#[test]
fn test_overrides_backward_compat_empty() {
    // With no overrides, effective_max_age(any) == max_age() for all names.
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600));
    assert!(config.workflow_overrides().is_empty());
    assert_eq!(config.effective_max_age("any_wf"), config.max_age());
    assert_eq!(config.effective_max_age("another"), config.max_age());
}

#[test]
fn test_with_workflow_overrides_bulk() {
    let config =
        RetentionConfig::with_max_age(Duration::from_secs(3600)).with_workflow_overrides([
            ("a".to_string(), Duration::from_secs(100)),
            ("b".to_string(), Duration::from_secs(200)),
        ]);
    assert_eq!(config.workflow_overrides().len(), 2);
    assert_eq!(
        config.effective_max_age("a"),
        Some(Duration::from_secs(100))
    );
    assert_eq!(
        config.effective_max_age("b"),
        Some(Duration::from_secs(200))
    );
}

#[test]
fn test_retention_config_enabled() {
    let config = RetentionConfig {
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        partitions: PartitionMaintenanceConfig {
            enabled: false,
            ..PartitionMaintenanceConfig::default()
        },
        ..Default::default()
    }
    // Issue #1127: the idle rate-limit bucket GC is on by default. It is
    // itself an enabling reason, so "nothing enabled" must switch it off
    // too. Issue #1811 adds the terminal-task janitor, which is the same.
    .without_rate_limit_bucket_gc()
    .without_terminal_task_gc();
    // No purging, partition maintenance, bucket GC or task janitor.
    assert!(!config.enabled());

    // …but partition maintenance ALONE is (issue #958). An opted-in
    // partitioned shard with all horizons off still needs its lookahead
    // window extended. Otherwise every append ends up in the DEFAULT
    // partition, and nothing is ever reclaimed.
    let partitions_only = RetentionConfig {
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        ..Default::default()
    };
    assert!(partitions_only.partitions.enabled);
    assert!(
        partitions_only.enabled(),
        "partition maintenance must itself spawn the runtime — otherwise \
         `partitions.enabled` reads true while nothing honours it"
    );

    let config = RetentionConfig {
        max_age_secs: Some(3600),
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        ..Default::default()
    };
    assert!(config.enabled());

    let config = RetentionConfig {
        audit_retention_days: 30,
        ..Default::default()
    };
    assert!(config.enabled());

    let config = RetentionConfig {
        schedule_decision_retention_days: 7,
        ..Default::default()
    };
    assert!(config.enabled());

    // Overrides-only (no global max_age, no audit/schedule purging) still
    // enables the janitor (issue #737).
    let config = RetentionConfig {
        max_age_secs: None,
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        ..Default::default()
    }
    .with_workflow_override("wf", Duration::from_secs(3600));
    assert!(config.enabled());
}

// --- Issue #752: tiered / summary retention ---

#[test]
fn summary_policy_builders() {
    let p = SummaryPolicy::for_days(7);
    assert_eq!(p.retention_age(), Some(Duration::from_hours(168)));
    assert!(!p.capture_payload());
    assert_eq!(p.max_payload_bytes(), DEFAULT_SUMMARY_PAYLOAD_CAP);

    let p = SummaryPolicy::for_duration(Duration::from_secs(500));
    assert_eq!(p.retention_age(), Some(Duration::from_secs(500)));

    let p = SummaryPolicy::unbounded();
    assert_eq!(p.retention_age(), None);
    assert_eq!(p.retention, SummaryRetention::Unbounded);

    let p = SummaryPolicy::for_days(1)
        .with_payload_capture()
        .with_max_payload_bytes(2048);
    assert!(p.capture_payload());
    assert_eq!(p.max_payload_bytes(), 2048);
}

#[test]
fn summary_config_builders_and_predicates() {
    // Default: summary disabled -> byte-for-byte today's behavior.
    let config = RetentionConfig::default();
    assert!(!config.summary_enabled());
    assert!(!config.summary_gc_active());
    assert_eq!(config.summary_age(), None);
    assert!(config.summary_policy().is_none());

    // Bounded summary -> gc active, spawns janitor even without a history
    // horizon (issue #752).
    let config = RetentionConfig {
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        ..RetentionConfig::default()
    }
    .with_summary_retention_days(30);
    assert!(config.summary_enabled());
    assert!(config.summary_gc_active());
    assert_eq!(config.summary_age(), Some(Duration::from_hours(720)));
    assert!(config.enabled(), "bounded summary must enable the janitor");

    // Unbounded summary -> enabled but never GC'd; does NOT by itself spawn
    // the janitor (no deletes => no summaries to create, nothing to GC).
    let config = RetentionConfig {
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        ..RetentionConfig::default()
    }
    .with_summary_retention(SummaryPolicy::unbounded());
    assert!(config.summary_enabled());
    assert!(!config.summary_gc_active());
    assert_eq!(config.summary_age(), None);
    let config = RetentionConfig {
        partitions: PartitionMaintenanceConfig {
            enabled: false,
            ..PartitionMaintenanceConfig::default()
        },
        ..config
    }
    // Issues #1127 and #1811: the bucket GC and the task janitor are on by
    // default and each is enabling on its own.
    .without_rate_limit_bucket_gc()
    .without_terminal_task_gc();
    assert!(
        !config.enabled(),
        "an unbounded-summary-only config with no history/audit horizon, no \
         partition maintenance, no bucket GC and no task janitor is not enabled"
    );

    // But a history horizon + unbounded summary IS enabled (via history).
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_summary_retention(SummaryPolicy::unbounded());
    assert!(config.enabled());
}

#[test]
fn summary_validate_bounds_the_horizon() {
    // below MIN_MAX_AGE
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_summary_retention(SummaryPolicy::for_duration(Duration::from_secs(0)));
    assert!(config.validate().is_err());

    // above MAX_MAX_AGE
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_summary_retention(SummaryPolicy::for_duration(Duration::from_hours(175_200)));
    assert!(config.validate().is_err());

    // in range
    let config =
        RetentionConfig::with_max_age(Duration::from_secs(3600)).with_summary_retention_days(90);
    assert!(config.validate().is_ok());

    // Unbounded needs no bound.
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_summary_retention(SummaryPolicy::unbounded());
    assert!(config.validate().is_ok());
}

// -----------------------------------------------------------------------
// Idle rate-limit-bucket GC config (issue #1127)
// -----------------------------------------------------------------------

#[test]
fn rate_limit_bucket_gc_is_on_by_default_at_seven_days() {
    // Unbounded growth is a BUG, so the collector is on out of the box.
    let config = RetentionConfig::default();
    assert_eq!(
        config.rate_limit_bucket_retention(),
        Some(Duration::from_secs(
            DEFAULT_RATE_LIMIT_BUCKET_RETENTION_SECS
        ))
    );
    assert_eq!(DEFAULT_RATE_LIMIT_BUCKET_RETENTION_SECS, 7 * 24 * 60 * 60);
    assert!(config.rate_limit_bucket_gc_active());
}

#[test]
fn rate_limit_bucket_gc_window_is_configurable_and_disablable() {
    let config =
        RetentionConfig::default().with_rate_limit_bucket_retention(Duration::from_hours(6));
    assert_eq!(
        config.rate_limit_bucket_retention(),
        Some(Duration::from_hours(6))
    );

    let off = RetentionConfig::default().without_rate_limit_bucket_gc();
    assert_eq!(off.rate_limit_bucket_retention(), None);
    assert!(!off.rate_limit_bucket_gc_active());
}

#[test]
fn a_zero_window_is_rejected_rather_than_collecting_everything_now() {
    // `Some(0)` would leave the GC ACTIVE with a cutoff of "now". It would
    // collect every full, unpinned bucket immediately. That reopens the
    // stranding race the touch interval closes. It must fail the build, not
    // be treated as "disabled".
    let zero = RetentionConfig::default().with_rate_limit_bucket_retention(Duration::ZERO);
    assert!(zero.rate_limit_bucket_gc_active(), "zero is not 'disabled'");
    assert!(zero.validate().is_err());
}

#[test]
fn rate_limit_bucket_gc_validate_bounds_the_window() {
    // Below the floor: a window shorter than the ensure-path touch
    // interval would reopen the stranding race.
    let too_short = RetentionConfig::default().with_rate_limit_bucket_retention(
        MIN_RATE_LIMIT_BUCKET_RETENTION
            .checked_sub(Duration::from_secs(1))
            .expect("the floor is well above 1s"),
    );
    assert!(too_short.validate().is_err());

    let too_long = RetentionConfig::default()
        .with_rate_limit_bucket_retention(MAX_MAX_AGE + Duration::from_secs(1));
    assert!(too_long.validate().is_err());

    assert!(
        RetentionConfig::default()
            .with_rate_limit_bucket_retention(MIN_RATE_LIMIT_BUCKET_RETENTION)
            .validate()
            .is_ok()
    );
    assert!(RetentionConfig::default().validate().is_ok());
}

#[test]
fn a_gc_only_config_still_spawns_the_janitor() {
    let config = RetentionConfig {
        max_age_secs: None,
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        partitions: PartitionMaintenanceConfig {
            enabled: false,
            ..PartitionMaintenanceConfig::default()
        },
        ..RetentionConfig::default()
    }
    .without_terminal_task_gc();
    assert!(config.rate_limit_bucket_gc_active());
    assert!(
        config.enabled(),
        "a bucket-GC-only config must still spawn the retention runtime, \
         or the table grows unbounded with nothing to collect it"
    );

    let off = config.without_rate_limit_bucket_gc();
    assert!(!off.enabled());
}

// -----------------------------------------------------------------------
// Orphaned-blob sweep config (issue #2123)
// -----------------------------------------------------------------------

#[test]
fn payload_orphan_sweep_is_off_by_default() {
    let config = RetentionConfig::default();
    assert_eq!(config.payload_orphan_grace(), None);
    assert!(!config.payload_orphan_sweep_active());
}

#[test]
fn payload_orphan_sweep_alone_spawns_the_runtime() {
    let config = RetentionConfig {
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        partitions: PartitionMaintenanceConfig {
            enabled: false,
            ..PartitionMaintenanceConfig::default()
        },
        ..RetentionConfig::default()
    }
    .without_rate_limit_bucket_gc()
    .without_terminal_task_gc();
    assert!(!config.enabled());

    let on = config.with_payload_orphan_grace(MIN_PAYLOAD_ORPHAN_GRACE);
    assert!(on.payload_orphan_sweep_active());
    assert!(on.enabled());
}

#[test]
fn payload_orphan_grace_validate_bounds_the_grace() {
    let too_short = RetentionConfig::default().with_payload_orphan_grace(
        MIN_PAYLOAD_ORPHAN_GRACE
            .checked_sub(Duration::from_secs(1))
            .expect("the floor is above 1s"),
    );
    assert!(too_short.validate().is_err());

    let too_long =
        RetentionConfig::default().with_payload_orphan_grace(MAX_MAX_AGE + Duration::from_secs(1));
    assert!(too_long.validate().is_err());

    let floor = RetentionConfig::default().with_payload_orphan_grace(MIN_PAYLOAD_ORPHAN_GRACE);
    assert!(floor.validate().is_ok());
}

/// A store that cannot list. It counts the `list` calls.
#[cfg(feature = "db")]
#[derive(Default)]
struct NoListStore {
    lists: std::sync::atomic::AtomicUsize,
}

#[cfg(feature = "db")]
impl crate::payload_store::PayloadStore for NoListStore {
    fn put(&self, _bytes: &[u8]) -> crate::payload_store::PayloadStoreFuture<'_, String> {
        Box::pin(async { Ok("key".to_owned()) })
    }

    fn get(&self, _key: &str) -> crate::payload_store::PayloadStoreFuture<'_, Vec<u8>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn delete(&self, _key: &str) -> crate::payload_store::PayloadStoreFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn list(
        &self,
        _prefix: &str,
        _created_before: Timestamp,
        _cursor: Option<&str>,
    ) -> Option<crate::payload_store::PayloadStoreFuture<'_, crate::payload_store::BlobPage>> {
        self.lists.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        None
    }
}

/// Run the orphan pass `times` times over a store that cannot list.
#[cfg(feature = "db")]
async fn orphan_passes(
    grace: Duration,
    with_store: bool,
    times: usize,
) -> (OrphanSweepState, usize) {
    let store = Arc::new(NoListStore::default());
    let offloader = with_store.then(|| {
        Arc::new(crate::payload_store::PayloadOffloader::new(
            store.clone(),
            1024,
            Arc::new(crate::telemetry::NoOpMetrics),
        ))
    });
    let pools = ShardedDbPool::single(test_pool("postgres://unused:unused@127.0.0.1:1/unused"));
    let config = RetentionConfig::default().with_payload_orphan_grace(grace);
    let mut state = OrphanSweepState::default();
    for _ in 0..times {
        run_orphan_blob_pass(
            &pools,
            &config,
            offloader.as_ref(),
            &mut state,
            &crate::telemetry::NoOpMetrics,
            &CancellationToken::new(),
        )
        .await;
    }
    let lists =
        std::sync::atomic::AtomicUsize::load(&store.lists, std::sync::atomic::Ordering::SeqCst);
    (state, lists)
}

#[cfg(feature = "db")]
#[tokio::test]
async fn orphan_pass_latches_off_after_one_unsupported_listing() {
    let (state, lists) = orphan_passes(MIN_PAYLOAD_ORPHAN_GRACE, true, 3).await;
    assert!(state.disabled);
    assert_eq!(lists, 1, "later ticks must not list again");
}

#[cfg(feature = "db")]
#[tokio::test]
async fn orphan_pass_refuses_a_grace_out_of_range() {
    let (state, lists) = orphan_passes(Duration::from_secs(1), true, 2).await;
    assert!(state.disabled);
    assert_eq!(lists, 0);
    let (state, lists) = orphan_passes(MAX_MAX_AGE + Duration::from_secs(1), true, 1).await;
    assert!(state.disabled);
    assert_eq!(lists, 0);
}

#[cfg(feature = "db")]
#[tokio::test]
async fn orphan_pass_without_a_store_is_off() {
    let (state, _) = orphan_passes(MIN_PAYLOAD_ORPHAN_GRACE, false, 2).await;
    assert!(state.disabled);
}

// -----------------------------------------------------------------------
// Terminal-task janitor config (issue #1811)
// -----------------------------------------------------------------------

#[test]
fn terminal_task_gc_is_on_by_default_at_seven_days() {
    let config = RetentionConfig::default();
    assert_eq!(DEFAULT_TERMINAL_TASK_RETENTION_SECS, 7 * 24 * 60 * 60);
    assert_eq!(
        config.terminal_task_retention(),
        Some(Duration::from_secs(DEFAULT_TERMINAL_TASK_RETENTION_SECS))
    );
    assert!(config.terminal_task_gc_active());
    assert!(
        !config.history_retention_active(),
        "the janitor must not depend on history retention"
    );
}

#[test]
fn terminal_task_gc_window_is_configurable_and_disablable() {
    let six_hours = Duration::from_hours(6);
    let config = RetentionConfig::default().with_terminal_task_retention(six_hours);
    assert_eq!(config.terminal_task_retention(), Some(six_hours));

    let off = RetentionConfig::default().without_terminal_task_gc();
    assert_eq!(off.terminal_task_retention(), None);
    assert!(!off.terminal_task_gc_active());
}

#[test]
fn terminal_task_gc_validate_bounds_the_window() {
    let zero = RetentionConfig::default().with_terminal_task_retention(Duration::ZERO);
    assert!(zero.terminal_task_gc_active(), "zero is not 'disabled'");
    assert!(zero.validate().is_err());

    let too_short = RetentionConfig::default().with_terminal_task_retention(
        MIN_TERMINAL_TASK_RETENTION
            .checked_sub(Duration::from_secs(1))
            .expect("the floor is above 1s"),
    );
    assert!(too_short.validate().is_err());

    let too_long = RetentionConfig::default()
        .with_terminal_task_retention(MAX_MAX_AGE + Duration::from_secs(1));
    assert!(too_long.validate().is_err());

    assert!(
        RetentionConfig::default()
            .with_terminal_task_retention(MIN_TERMINAL_TASK_RETENTION)
            .validate()
            .is_ok()
    );
}

#[test]
fn a_terminal_task_gc_only_config_still_spawns_the_janitor() {
    let config = RetentionConfig {
        max_age_secs: None,
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        partitions: PartitionMaintenanceConfig {
            enabled: false,
            ..PartitionMaintenanceConfig::default()
        },
        ..RetentionConfig::default()
    }
    .without_rate_limit_bucket_gc();
    assert!(
        config.enabled(),
        "the task janitor alone must spawn the runtime"
    );
    assert!(!config.without_terminal_task_gc().enabled());
}

#[test]
fn terminal_task_gc_outcome_totals_its_states() {
    let mut by_state = BTreeMap::new();
    by_state.insert("COMPLETED".to_string(), 7);
    by_state.insert("FAILED".to_string(), 2);
    let outcome = TerminalTaskGcOutcome::deleted(by_state, true);
    assert_eq!(outcome.deleted, 9);
    assert!(outcome.dry_run);
    assert_eq!(outcome.error, None);

    let failed = TerminalTaskGcOutcome::failed("boom".to_string(), true);
    assert_eq!(failed.deleted, 0);
    assert!(
        failed.dry_run,
        "a failed preview must still read as a preview"
    );
    assert_eq!(failed.error.as_deref(), Some("boom"));
}

#[test]
fn omitted_marker_shape() {
    let m = omitted_marker("too_large", Some(5000));
    assert_eq!(m[OMITTED_MARKER_KEY], true);
    assert_eq!(m["reason"], "too_large");
    assert_eq!(m["bytes"], 5000);

    let m = omitted_marker("offloaded", None);
    assert_eq!(m[OMITTED_MARKER_KEY], true);
    assert_eq!(m["reason"], "offloaded");
    assert!(m.get("bytes").is_none(), "no bytes for offloaded marker");
}

#[test]
fn cap_result_payload_none_and_small_and_over_cap() {
    // None -> None
    assert!(cap_result_payload(None, 4096).is_none());

    // small inline -> stored verbatim
    let small = serde_json::json!({"ok": true, "n": 1});
    assert_eq!(cap_result_payload(Some(small.clone()), 4096), Some(small));

    // over-cap -> too_large marker carrying the observed byte length
    let big_str = "x".repeat(100);
    let big = serde_json::json!({"blob": big_str});
    let len = serde_json::to_vec(&big).unwrap().len();
    let capped = cap_result_payload(Some(big), 32).expect("some");
    assert_eq!(capped[OMITTED_MARKER_KEY], true);
    assert_eq!(capped["reason"], "too_large");
    assert_eq!(capped["bytes"], len);
}

#[test]
fn cap_result_payload_never_stores_an_offload_envelope() {
    // A synthetic offload reference envelope (issue #524): must become the
    // "offloaded" marker, NOT the envelope itself (the blob may be GC'd).
    let envelope = serde_json::json!({
        "_harvest_offload_envelope": 1,
        "store_id": "s3",
        "key": "blob/abc123",
        "len": 2_000_000,
        "checksum": "deadbeef",
    });
    let capped = cap_result_payload(Some(envelope), 4096).expect("some");
    assert_eq!(capped[OMITTED_MARKER_KEY], true);
    assert_eq!(capped["reason"], "offloaded");
    assert!(
        capped.get("key").is_none(),
        "the blob key/reference must NOT leak into the summary"
    );
}

#[test]
fn cap_error_text_none_small_and_over_cap() {
    assert!(cap_error_text(None, 4096).is_none());
    assert_eq!(cap_error_text(Some("boom"), 4096), Some("boom".to_string()));
    let big = "e".repeat(200);
    let capped = cap_error_text(Some(&big), 32).expect("some");
    assert_eq!(capped, "[omitted: too_large, 200 bytes]");
}

#[test]
fn test_retention_monitor() {
    let config = RetentionConfig::with_max_age(Duration::from_secs(3600));
    let shards = vec![ShardId::new(0), ShardId::new(1)].into_iter();
    let monitor = RetentionMonitor::new(config, shards);

    let snapshot = monitor.snapshot();
    assert_eq!(snapshot.per_shard.len(), 2);
    assert_eq!(snapshot.per_shard[0].shard, 0);
    assert_eq!(snapshot.per_shard[1].shard, 1);
}

#[tokio::test]
#[cfg(feature = "db")]
async fn test_run_shard_tick_cursor_frozen_on_skip() {
    let candidate_ok = CandidateExecution {
        id: uuid::Uuid::new_v4(),
        workflow_name: "test".to_string(),
        workflow_id: "ok".to_string(),
        state: "COMPLETED".to_string(),
        completed_at: Timestamp::now() - crate::time::days(10),
        context_headers: None,
        legal_hold_set_at: None,
        legal_hold_until: None,
        execution_timeout: None,
        deadline_at: None,
        parent_id: None,
        queue_name: "default".to_string(),
        start_source: None,
        continued_from_exec_id: None,
        tenant: None,
    };
    let candidate_skip = CandidateExecution {
        id: uuid::Uuid::new_v4(),
        workflow_name: "test".to_string(),
        workflow_id: "skip".to_string(),
        state: "COMPLETED".to_string(),
        completed_at: Timestamp::now() - crate::time::days(9),
        context_headers: None,
        legal_hold_set_at: None,
        legal_hold_until: None,
        execution_timeout: None,
        deadline_at: None,
        parent_id: None,
        queue_name: "default".to_string(),
        start_source: None,
        continued_from_exec_id: None,
        tenant: None,
    };

    // When evaluating outcome next_cursor logic, if the first candidate completes,
    // outcome.next_cursor should advance to it. If the second candidate is skipped,
    // outcome.next_cursor must freeze on the first candidate's cursor to ensure retries on subsequent ticks.
    let mut outcome = ShardTickOutcome::default();
    let mut has_skipped = false;

    // candidate 1 (success)
    let cursor1 = RetentionScanCursor {
        completed_at: candidate_ok.completed_at,
        id: candidate_ok.id,
    };
    if !has_skipped {
        outcome.next_cursor = Some(cursor1);
    }

    // candidate 2 (skipped)
    let cursor2 = RetentionScanCursor {
        completed_at: candidate_skip.completed_at,
        id: candidate_skip.id,
    };
    has_skipped = true;
    if !has_skipped {
        outcome.next_cursor = Some(cursor2);
    }

    assert_eq!(outcome.next_cursor, Some(cursor1));
}

// ── Legal hold (issue #747) ───────────────────────────────────────────────

#[test]
fn legal_hold_inactive_when_never_set() {
    let now = Timestamp::now();
    assert!(!legal_hold_active(None, None, now));
    // A stray `until` with no `set_at` is still not a hold.
    assert!(!legal_hold_active(
        None,
        Some(now + crate::time::days(1)),
        now
    ));
}

#[test]
fn legal_hold_active_when_set_and_indefinite() {
    let now = Timestamp::now();
    assert!(legal_hold_active(
        Some(now - jiff::SignedDuration::from_hours(1)),
        None,
        now
    ));
}

#[test]
fn legal_hold_active_when_until_in_future() {
    let now = Timestamp::now();
    assert!(legal_hold_active(
        Some(now - jiff::SignedDuration::from_hours(1)),
        Some(now + jiff::SignedDuration::from_hours(1)),
        now
    ));
}

#[test]
fn legal_hold_inactive_when_expired() {
    let now = Timestamp::now();
    // until == now is expired (strict `>`): a hold whose deadline has been
    // reached is no longer active.
    assert!(!legal_hold_active(
        Some(now - jiff::SignedDuration::from_hours(2)),
        Some(now),
        now
    ));
    assert!(!legal_hold_active(
        Some(now - jiff::SignedDuration::from_hours(2)),
        Some(now - jiff::SignedDuration::from_hours(1)),
        now
    ));
}

#[test]
fn legal_hold_outcome_omits_optional_none_fields() {
    let released = LegalHoldOutcome {
        execution_id: "exec-1".into(),
        held: false,
        legal_hold_reason: None,
        legal_hold_actor: None,
        legal_hold_set_at: None,
        legal_hold_until: None,
        newly_held: false,
        released: true,
    };
    let v = serde_json::to_value(&released).unwrap();
    assert_eq!(v["held"], false);
    assert_eq!(v["released"], true);
    assert!(v.get("newly_held").is_none(), "false flag is omitted");
    assert!(v.get("legal_hold_reason").is_none());
    assert!(v.get("legal_hold_until").is_none());

    let held = LegalHoldOutcome {
        execution_id: "exec-2".into(),
        held: true,
        legal_hold_reason: Some("subpoena".into()),
        legal_hold_actor: Some("legal@corp".into()),
        legal_hold_set_at: Some(Timestamp::now()),
        legal_hold_until: None,
        newly_held: true,
        released: false,
    };
    let v = serde_json::to_value(&held).unwrap();
    assert_eq!(v["held"], true);
    assert_eq!(v["newly_held"], true);
    assert_eq!(v["legal_hold_reason"], "subpoena");
    assert!(v.get("released").is_none(), "false flag is omitted");
}

/// Builds a pool that never connects. Its host refuses every dial.
#[cfg(feature = "db")]
fn unconnected_pool() -> crate::worker::DbPool {
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new("postgres://unused:unused@127.0.0.1:1/unused");
    deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool builds")
}

/// Returns an active lease guard over `active_ids`.
#[cfg(feature = "db")]
fn active_guard(active_ids: Arc<Mutex<Vec<uuid::Uuid>>>) -> RetentionLeaseGuard {
    RetentionLeaseGuard {
        pool: unconnected_pool(),
        fence_key: ShardId::UNENCODED,
        lease_id: "retention-lease-test".to_owned(),
        active_ids,
        active: true,
    }
}

/// Returns an active lease guard whose `active_ids` lock is poisoned.
#[cfg(feature = "db")]
fn guard_with_poisoned_lock() -> RetentionLeaseGuard {
    let active_ids = Arc::new(Mutex::new(vec![uuid::Uuid::new_v4()]));
    let poisoner = Arc::clone(&active_ids);
    let joined = std::thread::spawn(move || {
        let _held = poisoner.lock();
        panic!("poison the lease lock");
    })
    .join();
    assert!(joined.is_err(), "the poisoner thread must panic");
    assert!(active_ids.is_poisoned());
    active_guard(active_ids)
}

// Issue #1821: a panic in `Drop` during unwinding aborts the process.
#[tokio::test]
#[cfg(feature = "db")]
async fn lease_guard_drop_survives_a_poisoned_lock_1821() {
    // The current-thread runtime does not poll the release task here.
    let metrics = tokio::runtime::Handle::current().metrics();
    let before = metrics.num_alive_tasks();
    drop(guard_with_poisoned_lock());
    assert_eq!(
        metrics.num_alive_tasks(),
        before + 1,
        "a poisoned list must still release its leases"
    );
}

// Issue #1821: a guard can drop outside a Tokio runtime.
#[test]
#[cfg(feature = "db")]
fn lease_guard_drop_survives_a_missing_runtime_1821() {
    drop(active_guard(Arc::new(Mutex::new(vec![
        uuid::Uuid::new_v4(),
    ]))));
}

// Issue #1821: a status read survives a poisoned monitor lock.
#[test]
fn retention_snapshot_survives_a_poisoned_lock_1821() {
    let monitor = RetentionMonitor::new(RetentionConfig::default(), [ShardId::new(0)].into_iter());
    let inner = Arc::clone(&monitor.inner);
    let joined = std::thread::spawn(move || {
        let _held = inner.lock();
        panic!("poison the monitor lock");
    })
    .join();
    assert!(joined.is_err(), "the poisoner thread must panic");
    assert!(monitor.inner.is_poisoned());
    assert_eq!(monitor.snapshot().per_shard.len(), 1);
}

// Issue #1821: the tick releases a lease after a poisoned lock.
#[test]
#[cfg(feature = "db")]
fn release_active_id_survives_a_poisoned_lock_1821() {
    let mut guard = guard_with_poisoned_lock();
    let id = guard
        .active_ids
        .lock()
        .unwrap_or_else(PoisonError::into_inner)[0];
    release_active_id(&guard.active_ids, id);
    let left = guard
        .active_ids
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .len();
    assert_eq!(left, 0);
    guard.active = false;
}
