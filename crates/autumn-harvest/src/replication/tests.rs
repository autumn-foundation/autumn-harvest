use super::*;
use crate::types::ShardId;

/// [`FenceRegistry`] is process-global, so the tests that mutate it must
/// not interleave with each other under the default parallel harness.
/// Tests in other modules take the same lock.
static REGISTRY_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn registry_guard() -> std::sync::MutexGuard<'static, ()> {
    REGISTRY_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn standby(state: &str, lag: Option<f64>, bytes: Option<i64>) -> StandbyLag {
    StandbyLag {
        state: state.to_string(),
        replay_lag_seconds: lag,
        lag_bytes: bytes,
    }
}

fn observed(standbys: Vec<StandbyLag>, slots: Vec<SlotLag>) -> ReplicationStatus {
    ReplicationStatus::Observed {
        standbys,
        slots,
        heartbeat: WatermarkReading::Unknown,
    }
}

// ── RPO source-of-truth precedence ─────────────────────────────────────

/// The watermark reading wins over `pg_stat_replication.replay_lag`.
///
/// Measured against a live pair of databases. With the apply worker of the
/// subscriber blocked, byte lag grew while `replay_lag` never left NULL. A
/// stuck logical apply worker stops sending the reply messages that
/// `replay_lag` comes from. Preferring the watermark makes the RPO real in
/// the only situation where anyone reads it.
#[test]
fn the_watermark_reading_wins_over_replay_lag() {
    let s = ReplicationStatus::Observed {
        standbys: vec![standby("streaming", Some(0.0), Some(1_000_000))],
        slots: vec![],
        heartbeat: WatermarkReading::Measured(41.5),
    };
    assert_eq!(s.rpo_seconds(), Some(41.5));
    assert!(!s.rpo_is_lower_bound());
}

/// A standby that has fallen off the end of the retained trail must NOT
/// fall back to `replay_lag`.
///
/// `replay_lag` freezes for a stuck logical apply worker. A stuck apply
/// worker is precisely how a trail gets exhausted. So the fallback would
/// replace a known-enormous RPO with a small stale one, just as an operator
/// decides whether to fail over. The floor is reported instead. It clears
/// any threshold, so the shard still pages. It is flagged as a lower bound,
/// not passed off as a measurement.
#[test]
fn an_exhausted_trail_reports_its_floor_not_a_stale_replay_lag() {
    let s = ReplicationStatus::Observed {
        // A frozen, reassuringly small replay_lag — the trap.
        standbys: vec![standby("streaming", Some(0.4), Some(9_000_000))],
        slots: vec![],
        heartbeat: WatermarkReading::BeyondTrail {
            floor_seconds: 3_600.0,
        },
    };
    assert_eq!(
        s.rpo_seconds(),
        Some(3_600.0),
        "the floor must win over a frozen replay_lag"
    );
    assert!(
        s.rpo_is_lower_bound(),
        "the caller must be able to tell a bound from a measurement"
    );
}

/// With no watermark, `replay_lag` is still better than nothing.
#[test]
fn replay_lag_is_the_rpo_fallback_when_no_watermark_exists() {
    let s = ReplicationStatus::Observed {
        standbys: vec![standby("streaming", Some(2.5), Some(10))],
        slots: vec![],
        heartbeat: WatermarkReading::Unknown,
    };
    assert_eq!(s.rpo_seconds(), Some(2.5));
    assert!(!s.rpo_is_lower_bound());
}

/// Neither source: unknown. Never zero.
#[test]
fn an_rpo_with_no_source_is_unknown_not_zero() {
    assert_eq!(observed(vec![], vec![]).rpo_seconds(), None);
    assert_eq!(
        ReplicationStatus::Unavailable {
            reason: "no grant".into()
        }
        .rpo_seconds(),
        None
    );
}

// ── R6: never report "0 seconds behind" when replication is dead ────────
#[test]
fn no_standbys_reports_unknown_lag_not_zero() {
    let s = observed(vec![], vec![]);
    assert_eq!(
        s.max_replay_lag_seconds(),
        None,
        "an empty standby set must be UNKNOWN, not 0"
    );
    assert_eq!(s.connected_standbys(), 0);
}

#[test]
fn unavailable_reports_unknown_lag() {
    let s = ReplicationStatus::Unavailable {
        reason: "permission denied".into(),
    };
    assert_eq!(s.max_replay_lag_seconds(), None);
    assert_eq!(s.max_lag_bytes(), None);
    assert_eq!(s.connected_standbys(), 0);
}

#[test]
fn lag_is_the_worst_standby_not_the_best() {
    let s = observed(
        vec![
            standby("streaming", Some(0.5), Some(100)),
            standby("streaming", Some(12.25), Some(9_000)),
        ],
        vec![],
    );
    assert_eq!(s.max_replay_lag_seconds(), Some(12.25));
    assert_eq!(s.max_lag_bytes(), Some(9_000));
    assert_eq!(s.connected_standbys(), 2);
}

/// A worst-case reduction must not let a healthy standby mask an
/// unmeasurable one (finding 9). This is the same defect as finding 1,
/// one layer down.
#[test]
fn an_unmeasurable_standby_is_not_masked_by_a_healthy_peer() {
    let s = observed(
        vec![
            standby("catchup", None, Some(1_000)),
            standby("streaming", Some(2.0), Some(10)),
        ],
        vec![],
    );
    assert_eq!(
        s.max_replay_lag_seconds(),
        None,
        "one standby with no replay_lag must make the whole reduction unknown, \
         not fall back to the healthy peer's small lag"
    );
}

/// A partial watermark reading must never fall back to `replay_lag`.
/// That column is a trap here precisely: it can look small and healthy
/// while the abandoned slot stays invisible in it (finding 1).
#[test]
fn a_partially_measured_reading_never_falls_back_to_replay_lag() {
    let s = ReplicationStatus::Observed {
        standbys: vec![standby("streaming", Some(0.3), Some(10))],
        slots: vec![],
        heartbeat: WatermarkReading::PartiallyMeasured {
            measured_seconds: Some(4.0),
            unmeasurable_slots: 1,
        },
    };
    assert_eq!(s.rpo_seconds(), Some(4.0));
    assert_eq!(s.unmeasurable_slot_count(), 1);
}

/// The measured side of a partial reading can itself be unconfirmed yet;
/// that must report unknown, not the frozen `replay_lag`.
#[test]
fn a_partially_measured_reading_with_no_confirmed_watermark_is_unknown() {
    let s = ReplicationStatus::Observed {
        standbys: vec![standby("streaming", Some(0.3), Some(10))],
        slots: vec![],
        heartbeat: WatermarkReading::PartiallyMeasured {
            measured_seconds: None,
            unmeasurable_slots: 1,
        },
    };
    assert_eq!(s.rpo_seconds(), None);
}

/// A failed watermark read must not become a fallback-eligible `Unknown`
/// (finding 12): the read failing is precisely when `replay_lag`
/// is least trustworthy.
#[test]
fn a_failed_watermark_read_never_falls_back_to_replay_lag() {
    let s = ReplicationStatus::Observed {
        standbys: vec![standby("streaming", Some(0.4), Some(9_000_000))],
        slots: vec![],
        heartbeat: WatermarkReading::Failed,
    };
    assert_eq!(
        s.rpo_seconds(),
        None,
        "a failed watermark read must report unknown, never a frozen replay_lag"
    );
}

#[test]
fn unmeasurable_slot_count_is_zero_outside_partial_readings() {
    assert_eq!(observed(vec![], vec![]).unmeasurable_slot_count(), 0);
    assert_eq!(
        ReplicationStatus::Unavailable {
            reason: "no grant".into()
        }
        .unmeasurable_slot_count(),
        0
    );
}

#[test]
fn a_connected_standby_with_null_replay_lag_is_not_silently_zero() {
    // pg_stat_replication.replay_lag is NULL until the first feedback
    // round-trip. Treating NULL as 0.0 would report a perfect RPO for an
    // unmeasured standby.
    let s = observed(vec![standby("catchup", None, Some(4_096))], vec![]);
    assert_eq!(s.max_replay_lag_seconds(), None);
    assert_eq!(s.max_lag_bytes(), Some(4_096));
    assert_eq!(s.connected_standbys(), 1);
}

#[test]
fn slot_bytes_are_counted_when_no_walsender_is_connected() {
    // A disabled subscription leaves the slot behind with no walsender:
    // the time lag is genuinely unknowable from the primary, but the byte
    // backlog is not.
    let s = observed(
        vec![],
        vec![SlotLag {
            slot_name: "harvest_dr_s0".into(),
            active: false,
            lag_bytes: Some(77),
        }],
    );
    assert_eq!(s.max_replay_lag_seconds(), None);
    assert_eq!(s.max_lag_bytes(), Some(77));
    assert_eq!(s.connected_standbys(), 0);
}

/// A published pin is immutable: a later worker cannot re-authorize an
/// earlier one.
///
/// Without this, a process hosting two workers had a hole straight through
/// the fence. A worker started *after* a fence publishes the new generation
/// and overwrites the shared pin. The already-running worker reads the
/// replacement in its claim gate and persist assert. It then silently
/// regains write authority over a database another region owns.
#[test]
fn a_published_pin_cannot_be_overwritten_with_a_different_generation() {
    let _serial = registry_guard();
    FenceRegistry::clear();

    FenceRegistry::publish(
        &[(ShardId::new(0), ShardGeneration::new(4))],
        ShardId::new(0),
    )
    .expect("first publish");

    // Idempotent: two workers covering the same shard at the same epoch.
    FenceRegistry::publish(
        &[(ShardId::new(0), ShardGeneration::new(4))],
        ShardId::new(0),
    )
    .expect("re-publishing the same generation is ordinary");

    // A worker started after a fence must be refused, not admitted.
    let conflict = FenceRegistry::publish(
        &[(ShardId::new(0), ShardGeneration::new(5))],
        ShardId::new(0),
    )
    .expect_err("re-pinning to a newer generation must be refused");
    let PublishConflict::Generation(conflict) = conflict else {
        panic!("expected a generation conflict, got {conflict:?}");
    };
    assert_eq!(conflict.shard_id, 0);
    assert_eq!(conflict.pinned, 4);
    assert_eq!(conflict.attempted, 5);

    // And the running worker's pin is untouched — it stays fenced.
    assert_eq!(
        FenceRegistry::expected(ShardId::new(0)),
        Some(ShardGeneration::new(4))
    );
    FenceRegistry::clear();
}

/// A rejected publish must not partially apply.
#[test]
fn a_rejected_publish_leaves_every_other_pin_untouched() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    FenceRegistry::publish(
        &[(ShardId::new(0), ShardGeneration::new(4))],
        ShardId::new(0),
    )
    .expect("first publish");

    // Shard 1 is new and would be accepted; shard 0 conflicts. The whole
    // publish must be refused rather than half-applied.
    FenceRegistry::publish(
        &[
            (ShardId::new(1), ShardGeneration::new(9)),
            (ShardId::new(0), ShardGeneration::new(5)),
        ],
        ShardId::new(0),
    )
    .expect_err("a conflicting publish must be refused wholesale");
    assert_eq!(
        FenceRegistry::expected(ShardId::new(1)),
        None,
        "the non-conflicting pin must not have been installed"
    );
    assert_eq!(
        FenceRegistry::expected(ShardId::new(0)),
        Some(ShardGeneration::new(4))
    );
    FenceRegistry::clear();
}

/// `register` must refuse a conflicting re-pin exactly like `publish`
/// (finding 3). It is the one other public entry point into the same
/// process-global state. An unconditional `insert` there was a hole
/// straight through the "write once per process" invariant.
#[test]
fn register_refuses_a_conflicting_re_pin() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    FenceRegistry::register(ShardId::new(0), ShardGeneration::new(4)).expect("first pin");
    // Idempotent re-registration is ordinary.
    FenceRegistry::register(ShardId::new(0), ShardGeneration::new(4))
        .expect("re-registering the same generation is ordinary");

    let conflict = FenceRegistry::register(ShardId::new(0), ShardGeneration::new(5))
        .expect_err("re-pinning to a different generation must be refused");
    assert_eq!(conflict.pinned, 4);
    assert_eq!(conflict.attempted, 5);
    assert_eq!(
        FenceRegistry::expected(ShardId::new(0)),
        Some(ShardGeneration::new(4)),
        "a refused register must not mutate the pin"
    );
    FenceRegistry::clear();
}

/// `publish`'s default shard must be conflict-checked exactly like its
/// generations (finding 13). The default shard resolves every
/// `UNENCODED` execution id. Two workers disagreeing about it is the
/// same process-wide hazard as a generation conflict.
#[test]
fn publish_refuses_a_conflicting_default_shard() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    FenceRegistry::publish(
        &[(ShardId::new(0), ShardGeneration::new(1))],
        ShardId::new(0),
    )
    .expect("first publish");

    // A new, non-conflicting generation but a DIFFERENT default shard.
    let conflict = FenceRegistry::publish(
        &[(ShardId::new(1), ShardGeneration::new(1))],
        ShardId::new(1),
    )
    .expect_err("a conflicting default shard must be refused");
    let PublishConflict::DefaultShard(conflict) = conflict else {
        panic!("expected a default-shard conflict, got {conflict:?}");
    };
    assert_eq!(conflict.pinned, 0);
    assert_eq!(conflict.attempted, 1);
    assert_eq!(
        FenceRegistry::expected(ShardId::new(1)),
        None,
        "a refused publish must not install the non-conflicting generation either"
    );
    FenceRegistry::clear();
}

/// `set_default_shard` must refuse a conflicting re-pin (finding 13).
/// It was unconditional like `register` was; the same fix applies.
#[test]
fn set_default_shard_refuses_a_conflicting_re_pin() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    FenceRegistry::set_default_shard(ShardId::new(0)).expect("first default shard");
    FenceRegistry::set_default_shard(ShardId::new(0))
        .expect("re-setting the same default shard is ordinary");

    let conflict = FenceRegistry::set_default_shard(ShardId::new(1))
        .expect_err("re-pinning the default shard must be refused");
    assert_eq!(conflict.pinned, 0);
    assert_eq!(conflict.attempted, 1);
    FenceRegistry::clear();
}

// ── advisory keyspace ──────────────────────────────────────────────────

/// The watermark lock must not collide with the concurrency-key locks it
/// shares the single-argument advisory keyspace with.
///
/// Those are `hashtext(key)::bigint`, and `hashtext` returns `int4`, so
/// they can only land in `i32::MIN..=i32::MAX`. Keys strictly above that
/// range make a collision impossible by construction. This test pins that.
/// Otherwise a DR sampler could silently block the concurrency-key claim of
/// a workflow.
#[cfg(feature = "db")]
#[test]
fn heartbeat_lock_keys_sit_outside_the_concurrency_key_range() {
    for shard in [0_i32, 1, 7, 255, i32::MAX] {
        let key = super::db::heartbeat_lock_key(shard);
        assert!(
            key > i64::from(i32::MAX),
            "shard {shard} key {key} falls inside the hashtext keyspace"
        );
    }
    // Distinct per shard, so two shards never contend for one beat.
    assert_ne!(
        super::db::heartbeat_lock_key(0),
        super::db::heartbeat_lock_key(1)
    );
}

/// The fence pass key sits outside the `hashtext` range, differs per
/// shard, and never equals a heartbeat key (issue #1823).
#[cfg(feature = "db")]
#[test]
fn fence_pass_lock_keys_are_distinct_and_outside_the_hashtext_range() {
    for shard in [0_i32, 1, 7, 255, i32::MAX] {
        let key = super::db::fence_pass_lock_key(shard);
        assert!(key > i64::from(i32::MAX), "shard {shard} key {key}");
        assert_ne!(key, super::db::heartbeat_lock_key(shard));
    }
    assert_ne!(
        super::db::fence_pass_lock_key(0),
        super::db::fence_pass_lock_key(1)
    );
}

// ── promotion: identifier quoting ──────────────────────────────────────
//
// `db`-gated with the helpers themselves. `autumn-harvest-sqlite` builds
// this crate without that feature, so the helpers are not compiled. CI's
// `clippy -p autumn-harvest-sqlite -- -D warnings` fails the build on the
// unused items.

/// Catalog identifiers go into `setval` SQL inline (they cannot be bind
/// parameters), so they must be *quoted*, not merely *screened*.
///
/// An earlier revision screened with a lowercase-only predicate and
/// silently skipped anything else. That was wrong twice over. An embedder
/// on a `PascalCase` ORM schema (Prisma, `TypeORM`, EF Core) had **every**
/// sequence skipped while `harvest dr promote` reported success. An
/// ordinary table named `user` or `order` passed the screen, then failed as
/// a bare keyword in the generated SQL.
#[cfg(feature = "db")]
#[test]
fn identifiers_are_quoted_not_screened() {
    assert_eq!(quote_ident("harvest_events"), "\"harvest_events\"");
    assert_eq!(quote_ident("User"), "\"User\"");
    // Reserved words are ordinary identifiers once quoted.
    assert_eq!(quote_ident("user"), "\"user\"");
    assert_eq!(quote_ident("order"), "\"order\"");
    // A quote inside an identifier is doubled, which is the complete
    // escape for a Postgres quoted identifier.
    assert_eq!(quote_ident("we\"ird"), "\"we\"\"ird\"");
}

#[cfg(feature = "db")]
#[test]
fn qualified_names_are_schema_pinned() {
    assert_eq!(
        qualified("public", "harvest_events"),
        "\"public\".\"harvest_events\""
    );
}

// ── fencing mode (issue #1823) ─────────────────────────────────────────
#[test]
fn the_default_mode_is_auto() {
    assert_eq!(DrFencing::default(), DrFencing::Auto);
    assert_eq!(DrConfig::default().fencing, DrFencing::Auto);
}

#[test]
fn auto_fences_exactly_when_a_dr_marker_is_found() {
    assert_eq!(DrFencing::Auto.resolve(false), Ok(false));
    assert_eq!(DrFencing::Auto.resolve(true), Ok(true));
}

#[test]
fn enabled_always_fences() {
    assert_eq!(DrFencing::Enabled.resolve(false), Ok(true));
    assert_eq!(DrFencing::Enabled.resolve(true), Ok(true));
}

#[test]
fn disabled_refuses_a_dr_database() {
    assert_eq!(DrFencing::Disabled.resolve(false), Ok(false));
    let refusal = DrFencing::Disabled
        .resolve(true)
        .expect_err("a disagreeing config must refuse to start");
    assert!(refusal.contains("Disabled"), "{refusal}");
    assert!(refusal.contains("DR"), "{refusal}");
    // The fix must not select Disabled again.
    assert!(
        refusal.contains("with_dr_fencing_mode(DrFencing::Auto)"),
        "{refusal}"
    );
}

#[test]
fn markers_report_dr_when_any_signal_is_present() {
    assert!(!DrMarkers::default().is_dr());
    let row = DrMarkers {
        generation_shards: vec![ShardId::new(4)],
        ..DrMarkers::default()
    };
    assert!(row.is_dr());
    let slot = DrMarkers {
        dr_slots: 1,
        ..DrMarkers::default()
    };
    assert!(slot.is_dr());
    let subscription = DrMarkers {
        dr_subscriptions: 1,
        ..DrMarkers::default()
    };
    assert!(subscription.is_dr());
}

/// Any logical subscription makes a standby, whatever its name (issue
/// #1823). `Enabled` exists for replication that does not use the DR
/// prefix, and subscriber tables stay writable.
#[test]
fn any_subscription_makes_a_standby() {
    let custom = DrMarkers {
        subscriptions: 1,
        ..DrMarkers::default()
    };
    assert!(custom.is_standby());
    assert!(
        !custom.is_dr(),
        "a custom subscription alone is not a DR marker"
    );
    assert!(!DrMarkers::default().is_standby());
}

#[test]
fn the_mode_serializes_in_snake_case() {
    assert_eq!(
        serde_json::to_value(DrFencing::Auto).unwrap(),
        serde_json::json!("auto")
    );
    assert_eq!(
        serde_json::to_value(DrFencing::Disabled).unwrap(),
        serde_json::json!("disabled")
    );
}

/// A held shard is pinned to a sentinel no row holds, and release
/// removes only that sentinel (issue #1823).
#[test]
fn a_held_shard_fails_closed_until_released() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    FenceRegistry::hold(&[ShardId::new(3)], ShardId::new(3)).expect("hold");
    assert!(FenceRegistry::is_held(ShardId::new(3)));
    assert!(FenceRegistry::is_enabled(), "a held shard is checked");
    assert_eq!(
        FenceRegistry::binding(ShardId::UNENCODED),
        Some((ShardId::new(3), HELD)),
        "pre-sharding ids resolve to the held default shard"
    );

    // A second holder keeps the shard held until it releases too.
    FenceRegistry::hold(&[ShardId::new(3)], ShardId::new(3)).expect("second holder");
    FenceRegistry::release_held(ShardId::new(3));
    assert!(
        FenceRegistry::is_held(ShardId::new(3)),
        "one holder remains"
    );

    FenceRegistry::release_held(ShardId::new(3));
    assert!(!FenceRegistry::is_held(ShardId::new(3)));
    assert_eq!(FenceRegistry::expected(ShardId::new(3)), None);
    assert!(!FenceRegistry::is_enabled(), "nothing left to check");

    // A real pin is never released, and never replaced by a hold.
    FenceRegistry::register(ShardId::new(4), ShardGeneration(2)).expect("pin");
    FenceRegistry::hold(&[ShardId::new(4)], ShardId::new(3)).expect("hold skips a pin");
    FenceRegistry::release_held(ShardId::new(4));
    assert_eq!(
        FenceRegistry::expected(ShardId::new(4)),
        Some(ShardGeneration(2))
    );
    FenceRegistry::clear();
}

/// A release that races a publish must not switch the fence off over
/// the new pin (issue #1823). The flag and the map change under one lock.
#[test]
fn a_release_racing_a_publish_leaves_the_fence_on() {
    let _serial = registry_guard();
    for round in 0..2_000 {
        FenceRegistry::clear();
        FenceRegistry::hold(&[ShardId::new(3)], ShardId::new(3)).expect("hold");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = {
            let barrier = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                FenceRegistry::release_held(ShardId::new(3));
            })
        };
        barrier.wait();
        FenceRegistry::register(ShardId::new(4), ShardGeneration(2)).expect("pin");
        release.join().expect("release thread");
        assert!(
            FenceRegistry::is_enabled(),
            "round {round}: a live pin must keep the fence on"
        );
        assert_eq!(
            FenceRegistry::binding(ShardId::new(4)),
            Some((ShardId::new(4), ShardGeneration(2)))
        );
    }
    FenceRegistry::clear();
}

/// A second hold that races the first holder's release keeps the shard
/// held (issue #1823). The sentinel and the holder count change under
/// one lock, so the shard is never left unpinned between them.
#[test]
fn a_hold_racing_a_release_keeps_the_shard_held() {
    let _serial = registry_guard();
    for round in 0..2_000 {
        FenceRegistry::clear();
        FenceRegistry::hold(&[ShardId::new(3)], ShardId::new(3)).expect("first holder");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = {
            let barrier = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                FenceRegistry::release_held(ShardId::new(3));
            })
        };
        barrier.wait();
        FenceRegistry::hold(&[ShardId::new(3)], ShardId::new(3)).expect("second holder");
        release.join().expect("release thread");
        assert!(
            FenceRegistry::is_held(ShardId::new(3)),
            "round {round}: the second holder keeps the shard held"
        );
    }
    FenceRegistry::clear();
}

// ── fence registry ─────────────────────────────────────────────────────
#[test]
fn registry_round_trips_and_defaults_to_disabled() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    assert!(
        !FenceRegistry::is_enabled(),
        "an empty registry fences nothing"
    );
    assert_eq!(FenceRegistry::expected(ShardId::new(3)), None);

    FenceRegistry::register(ShardId::new(3), ShardGeneration(7)).expect("first registration");
    assert!(FenceRegistry::is_enabled());
    assert_eq!(
        FenceRegistry::expected(ShardId::new(3)),
        Some(ShardGeneration(7))
    );
    assert_eq!(FenceRegistry::expected(ShardId::new(4)), None);

    FenceRegistry::clear();
    assert!(!FenceRegistry::is_enabled());
}

/// A fenced-out process stops every registered worker, not only the one
/// that saw the bump (issue #1823). A late registration stops at once.
#[test]
fn fenced_out_stops_every_registered_worker() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    FenceRegistry::register(ShardId::new(0), ShardGeneration(1)).expect("pin");
    let first = tokio_util::sync::CancellationToken::new();
    let second = tokio_util::sync::CancellationToken::new();
    FenceRegistry::register_worker_shutdown(&first);
    FenceRegistry::register_worker_shutdown(&second);
    FenceRegistry::mark_fenced_out();
    assert!(first.is_cancelled() && second.is_cancelled());
    let late = tokio_util::sync::CancellationToken::new();
    FenceRegistry::register_worker_shutdown(&late);
    assert!(late.is_cancelled());
    FenceRegistry::clear();
}

/// A process reserves one mode, fenced or unfenced, atomically (issue
/// #1823). The other mode is refused until the registry is cleared.
#[test]
fn a_process_reserves_one_fence_mode() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    assert!(
        FenceRegistry::reserve_mode(true)
            .map(ModeReservation::keep)
            .is_ok()
    );
    assert!(
        FenceRegistry::reserve_mode(true)
            .map(ModeReservation::keep)
            .is_ok(),
        "same mode is fine"
    );
    assert!(FenceRegistry::reserve_mode(false).is_err());
    FenceRegistry::clear();
    assert!(
        FenceRegistry::reserve_mode(false)
            .map(ModeReservation::keep)
            .is_ok()
    );
    assert!(FenceRegistry::reserve_mode(true).is_err());
    FenceRegistry::clear();
}

/// A failed startup gives back its mode reservation (issue #1823). A
/// worker in the other mode can then start.
#[test]
fn a_failed_startup_gives_back_its_mode_reservation() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    let failed = FenceRegistry::reserve_mode(true).expect("reserve");
    drop(failed);
    assert!(
        FenceRegistry::reserve_mode(false).is_ok(),
        "a failed fenced startup must not block an unfenced worker"
    );
    FenceRegistry::clear();
}

/// A failed startup gives back only its own reservation (issue #1823). A
/// fenced worker that started still blocks an unfenced one.
#[test]
fn a_failed_startup_keeps_another_workers_mode() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    FenceRegistry::reserve_mode(true)
        .map(ModeReservation::keep)
        .expect("the first worker starts");
    let failed = FenceRegistry::reserve_mode(true).expect("reserve");
    drop(failed);
    assert!(
        FenceRegistry::reserve_mode(false).is_err(),
        "a started fenced worker still blocks an unfenced worker"
    );
    FenceRegistry::clear();
}

/// A fenced-out process skips its shutdown writes (issue #1823). The flag
/// counts only while the fence is on, and a clear resets it.
#[test]
fn the_fenced_out_flag_follows_the_registry() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    FenceRegistry::mark_fenced_out();
    assert!(
        !FenceRegistry::is_fenced_out(),
        "an unfenced process is never fenced out"
    );
    FenceRegistry::register(ShardId::new(0), ShardGeneration(1)).expect("pin");
    assert!(FenceRegistry::is_fenced_out());
    FenceRegistry::clear();
    assert!(!FenceRegistry::is_fenced_out());
}

#[test]
fn unencoded_execution_shard_resolves_to_the_default_shard() {
    let _serial = registry_guard();
    FenceRegistry::clear();
    FenceRegistry::register(ShardId::new(0), ShardGeneration(2)).expect("first registration");
    FenceRegistry::set_default_shard(ShardId::new(0)).expect("first default shard");
    assert_eq!(
        FenceRegistry::expected(ShardId::UNENCODED),
        Some(ShardGeneration(2)),
        "pre-sharding execution ids must still be fenced via the default shard"
    );
    FenceRegistry::clear();
}
