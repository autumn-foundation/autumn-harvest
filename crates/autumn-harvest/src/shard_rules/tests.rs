use std::time::Duration;

use super::*;
use crate::policy::{Schedule, WorkflowSchedule};
use crate::shard::{ShardPlacement, ShardPlacementError, ShardRouter};
use crate::types::ShardId;

fn s(id: i32) -> ShardId {
    ShardId::new(id)
}

/// Four readable shards. Shard 3 is drained, and shard 2 is reserved for pins.
fn router() -> ShardRouter {
    ShardRouter::new(vec![s(0), s(1), s(2), s(3)], vec![s(0), s(1), s(2)], s(0))
        .with_residency_map([("eu".to_string(), s(1)), ("vault".to_string(), s(2))])
        .with_reserved_shards([s(2)])
}

/// A deterministic id minter: `id-0`, `id-1` and so on.
fn counter() -> impl FnMut() -> String {
    let mut next = 0_u32;
    move || {
        let id = format!("id-{next}");
        next += 1;
        id
    }
}

/// The shard choice that the Postgres start handler made inline.
///
/// It is the body of `api/start.rs` before the extraction, with the log line
/// left out. It is the oracle for [`plan_start_shard_with`].
fn postgres_handler_reference(
    router: &ShardRouter,
    input: &StartPlacementInput<'_>,
    mut mint: impl FnMut() -> String,
) -> Result<(ShardId, String, bool), ShardPlacementError> {
    let explicit_workflow_id = input.workflow_id.is_some();
    let mut workflow_id = input.workflow_id.map_or_else(&mut mint, str::to_owned);
    let placement = input.placement;
    let shard = if placement.is_auto() {
        if let Some(key) = input.idempotency_key
            && !explicit_workflow_id
        {
            router.pick_for_idempotency_key(input.workflow_name, key)
        } else {
            router.pick_for_new_workflow(input.workflow_name, &workflow_id)
        }
    } else {
        router.resolve_placement_for_lookup(placement, input.workflow_name, &workflow_id)?
    };
    let pin_is_writable = placement.is_auto() || router.is_writable(shard);
    if (input.idempotency_key.is_some() || !placement.is_auto())
        && !explicit_workflow_id
        && pin_is_writable
        && router.accepts_unpinned(shard)
    {
        let mut attempts = 0_u32;
        while router.pick_for_new_workflow(input.workflow_name, &workflow_id) != shard {
            attempts += 1;
            if attempts > 10_000 {
                break;
            }
            workflow_id = mint();
        }
    }
    Ok((shard, workflow_id, pin_is_writable))
}

#[test]
fn plan_start_shard_matches_the_postgres_handler_for_each_case() {
    let router = router();
    let auto = ShardPlacement::Auto;
    let pin1 = ShardPlacement::Shard(s(1));
    let pin_drained = ShardPlacement::Shard(s(3));
    let pin_reserved = ShardPlacement::Shard(s(2));
    let eu = ShardPlacement::residency_key("eu");
    let vault = ShardPlacement::residency_key("vault");
    let unknown_pin = ShardPlacement::Shard(s(9));
    let unknown_key = ShardPlacement::residency_key("mars");
    let blank_key = ShardPlacement::residency_key("  ");
    let placements = [
        &auto,
        &pin1,
        &pin_drained,
        &pin_reserved,
        &eu,
        &vault,
        &unknown_pin,
        &unknown_key,
        &blank_key,
    ];
    for name in ["orders", "billing"] {
        for workflow_id in [None, Some("order-7"), Some("order-42")] {
            for idempotency_key in [None, Some("key-a"), Some("key-b")] {
                for placement in placements {
                    let input = StartPlacementInput {
                        workflow_name: name,
                        workflow_id,
                        idempotency_key,
                        placement,
                    };
                    let expected = postgres_handler_reference(&router, &input, counter());
                    let actual = plan_start_shard_with(&router, &input, counter())
                        .map(|plan| (plan.shard, plan.workflow_id, plan.pin_is_writable));
                    assert_eq!(actual, expected, "case {input:?}");
                }
            }
        }
    }
}

#[test]
fn a_keyed_start_with_no_id_routes_by_the_key() {
    let router = router();
    let input = StartPlacementInput {
        workflow_name: "orders",
        workflow_id: None,
        idempotency_key: Some("key-a"),
        placement: &ShardPlacement::Auto,
    };
    let plan = plan_start_shard(&router, &input).expect("an unpinned start resolves");
    assert_eq!(
        plan.shard,
        router.pick_for_idempotency_key("orders", "key-a")
    );
    assert_eq!(
        router.pick_for_new_workflow("orders", &plan.workflow_id),
        plan.shard,
        "the minted id hashes to the key shard"
    );
    assert!(plan.pin_is_writable);
}

#[test]
fn a_keyed_start_with_an_explicit_id_routes_by_the_id() {
    let router = router();
    let input = StartPlacementInput {
        workflow_name: "orders",
        workflow_id: Some("order-7"),
        idempotency_key: Some("key-a"),
        placement: &ShardPlacement::Auto,
    };
    let plan = plan_start_shard(&router, &input).expect("an unpinned start resolves");
    assert_eq!(
        plan.shard,
        router.pick_for_new_workflow("orders", "order-7")
    );
    assert_eq!(plan.workflow_id, "order-7");
}

#[test]
fn place_start_with_no_id_mints_an_id_that_hashes_to_its_own_shard() {
    let router = router();
    let pin = ShardPlacement::Shard(s(1));
    let eu = ShardPlacement::residency_key("eu");
    for (placement, key) in [
        (&ShardPlacement::Auto, None),
        (&ShardPlacement::Auto, Some("key-a")),
        (&pin, None),
        (&eu, Some("key-b")),
    ] {
        for _ in 0..32 {
            let input = StartPlacementInput {
                workflow_name: "orders",
                workflow_id: None,
                idempotency_key: key,
                placement,
            };
            let plan = plan_start_shard(&router, &input).expect("the placement resolves");
            assert_eq!(
                router.pick_for_new_workflow("orders", &plan.workflow_id),
                plan.shard,
                "a minted id of {placement:?} with key {key:?} hashes to its shard"
            );
        }
    }
}

#[test]
fn a_pin_at_a_drained_shard_resolves_for_the_dedup_probe_and_mints_nothing() {
    let router = router();
    let input = StartPlacementInput {
        workflow_name: "orders",
        workflow_id: None,
        idempotency_key: Some("key-a"),
        placement: &ShardPlacement::Shard(s(3)),
    };
    let mut mints = 0_u32;
    let plan = plan_start_shard_with(&router, &input, || {
        mints += 1;
        format!("id-{mints}")
    })
    .expect("a lookup resolves a drained pin");
    assert_eq!(plan.shard, s(3));
    assert!(
        !plan.pin_is_writable,
        "the fresh start refuses the pin later"
    );
    assert_eq!(mints, 1, "only the first id is minted");
}

#[test]
fn a_pin_at_a_reserved_shard_keeps_its_first_id() {
    let router = router();
    let input = StartPlacementInput {
        workflow_name: "orders",
        workflow_id: None,
        idempotency_key: None,
        placement: &ShardPlacement::residency_key("vault"),
    };
    let mut mints = 0_u32;
    let plan = plan_start_shard_with(&router, &input, || {
        mints += 1;
        format!("id-{mints}")
    })
    .expect("a reserved shard is writable");
    assert_eq!(plan.shard, s(2));
    assert!(plan.pin_is_writable);
    assert_eq!(
        plan.workflow_id, "id-1",
        "no id can hash to a reserved shard"
    );
}

#[test]
fn an_unresolvable_pin_is_an_error_and_never_a_rehash() {
    let router = router();
    let unknown = ShardPlacement::Shard(s(9));
    let input = StartPlacementInput {
        workflow_name: "orders",
        workflow_id: Some("order-7"),
        idempotency_key: None,
        placement: &unknown,
    };
    assert!(matches!(
        plan_start_shard(&router, &input),
        Err(ShardPlacementError::UnknownShard { .. })
    ));
}

#[test]
fn the_mint_stops_at_the_cap_and_refuses_the_start() {
    let router = router();
    let target = router.pick_for_idempotency_key("orders", "key-a");
    let elsewhere = (0..1_000)
        .map(|n| format!("stuck-{n}"))
        .find(|id| router.pick_for_new_workflow("orders", id) != target)
        .expect("some id hashes away from the key shard");
    let input = StartPlacementInput {
        workflow_name: "orders",
        workflow_id: None,
        idempotency_key: Some("key-a"),
        placement: &ShardPlacement::Auto,
    };
    let mut mints = 0_u32;
    let error = plan_start_shard_with(&router, &input, || {
        mints += 1;
        elsewhere.clone()
    })
    .expect_err("an id of another shard is never kept");
    assert_eq!(
        error,
        ShardPlacementError::MintExhausted {
            shard: target,
            attempts: MINT_CAP,
        }
    );
    assert!(error.is_retryable());
    assert_eq!(
        mints,
        MINT_CAP + 1,
        "the first id and one id for each retry"
    );
}

#[test]
fn the_mint_cap_grows_with_the_shard_count() {
    assert_eq!(
        mint_cap(&router()),
        MINT_CAP,
        "a small router keeps the floor"
    );
    let slots = fleet_slot_shards(FLEET_SLOT_COUNT).expect("the full slot set");
    let wide = ShardRouter::new(slots.clone(), slots, s(0));
    assert_eq!(
        mint_cap(&wide),
        FLEET_SLOT_COUNT * MINT_TRIES_PER_SHARD,
        "the cap scales with the writable shards"
    );
}

/// A fixed cap of 10000 mints failed for about half of the pinned starts on
/// the full slot set.
#[test]
fn a_pinned_start_on_the_full_slot_set_mints_an_id_of_its_slot() {
    let slots = fleet_slot_shards(FLEET_SLOT_COUNT).expect("the full slot set");
    let router = ShardRouter::new(slots.clone(), slots, s(0));
    for slot in [0, 1, 8_191, 16_383] {
        let pin = ShardPlacement::Shard(s(slot));
        let input = StartPlacementInput {
            workflow_name: "orders",
            workflow_id: None,
            idempotency_key: None,
            placement: &pin,
        };
        let plan = plan_start_shard(&router, &input).expect("a mint lands on the slot");
        assert_eq!(plan.shard, s(slot));
        assert_eq!(
            router.pick_for_new_workflow("orders", &plan.workflow_id),
            s(slot),
            "{}",
            plan.workflow_id
        );
    }
}

/// The fast check of a mint must agree with the full pick for each router
/// shape: plain, drained, reserved and with a repeated shard.
#[test]
fn the_new_workflow_target_agrees_with_the_full_pick() {
    let routers = [
        ShardRouter::new(
            vec![s(0), s(1), s(2), s(3)],
            vec![s(0), s(1), s(2), s(3)],
            s(0),
        ),
        ShardRouter::new(vec![s(0), s(1), s(2), s(3)], vec![s(0), s(1), s(2)], s(0)),
        router(),
        ShardRouter::new(
            vec![s(0), s(1), s(1), s(2)],
            vec![s(0), s(1), s(1), s(2)],
            s(0),
        ),
        ShardRouter::new(vec![s(5)], vec![s(5)], s(5)),
    ];
    let mut ids = counter();
    for router in &routers {
        for shard in router.readable_shards().iter().copied().chain([s(9)]) {
            let target = router.new_workflow_target(shard);
            for _ in 0..256 {
                let id = ids();
                assert_eq!(
                    target.is_picked("orders", &id),
                    router.pick_for_new_workflow("orders", &id) == shard,
                    "{router:?} {shard:?} {id}"
                );
            }
        }
    }
}

#[test]
fn fleet_slot_shards_spreads_over_the_slot_space_and_doubling_keeps_each_slot() {
    assert_eq!(fleet_slot_shards(1), Ok(vec![s(0)]));
    assert_eq!(
        fleet_slot_shards(4),
        Ok(vec![s(0), s(4096), s(8192), s(12_288)])
    );
    let full = fleet_slot_shards(FLEET_SLOT_COUNT).expect("the full slot space is valid");
    assert_eq!(full.len(), 16_384);
    assert_eq!(full.first(), Some(&s(0)));
    assert_eq!(full.last(), Some(&s(16_383)));
    let mut count = 1;
    while count < FLEET_SLOT_COUNT {
        let narrow = fleet_slot_shards(count).expect("a power of two is valid");
        let wide = fleet_slot_shards(count * 2).expect("a power of two is valid");
        assert_eq!(narrow.len(), usize::try_from(count).expect("small count"));
        assert!(
            narrow.iter().all(|slot| wide.contains(slot)),
            "doubling {count} keeps every slot"
        );
        assert!(narrow.windows(2).all(|pair| pair[0] < pair[1]));
        count *= 2;
    }
}

#[test]
fn fleet_slot_shards_refuses_a_count_that_is_not_a_power_of_two() {
    for shard_count in [0, 3, 6, 100, 16_383, 16_385, 32_768, u32::MAX] {
        assert_eq!(
            fleet_slot_shards(shard_count),
            Err(FleetSlotCountError { shard_count }),
            "{shard_count} is refused"
        );
    }
}

#[test]
fn an_all_writable_shards_schedule_targets_every_writable_shard() {
    let router = ShardRouter::new(vec![s(0), s(1), s(2)], vec![s(0), s(1)], s(0));
    let plain = WorkflowSchedule::new("nightly", Schedule::Interval(Duration::from_secs(60)));
    let every = WorkflowSchedule::new("probe", Schedule::Interval(Duration::from_secs(60)))
        .with_all_writable_shards();
    assert!(schedule_targets_shard(&plain, &router, s(0)));
    assert!(!schedule_targets_shard(&plain, &router, s(1)));
    assert!(schedule_targets_shard(&every, &router, s(0)));
    assert!(schedule_targets_shard(&every, &router, s(1)));
    assert!(
        !schedule_targets_shard(&every, &router, s(2)),
        "a readable shard that is not writable gets no schedule"
    );
    let mut dag = WorkflowSchedule::new("etl", Schedule::Interval(Duration::from_secs(60)));
    dag.dag_name = Some("etl".to_string());
    let owner = router.pick_for_dag("etl");
    assert_eq!(workflow_schedule_shard(&dag, &router), owner);
    for shard in [s(0), s(1), s(2)] {
        assert_eq!(schedule_targets_shard(&dag, &router, shard), shard == owner);
    }
}

#[test]
fn scheduled_fire_exec_id_encodes_when_the_backend_asks() {
    let shard = s(4096);
    let plain = scheduled_fire_exec_id("nightly", false, shard, FireEncoding::DagOrCanary);
    assert_eq!(
        plain.shard(),
        ShardId::UNENCODED,
        "Postgres keeps a plain fire unencoded"
    );
    let dag = scheduled_fire_exec_id("etl", true, shard, FireEncoding::DagOrCanary);
    assert_eq!(dag.shard(), shard);
    let canary = scheduled_fire_exec_id(
        "__harvest_canary_probe__default",
        false,
        shard,
        FireEncoding::DagOrCanary,
    );
    assert_eq!(canary.shard(), shard);
    for (name, is_dag) in [("nightly", false), ("etl", true)] {
        let always = scheduled_fire_exec_id(name, is_dag, shard, FireEncoding::Always);
        assert_eq!(always.shard(), shard, "an encoding backend encodes {name}");
    }
    assert!(scheduled_fire_encodes_shard("etl", true));
    assert!(!scheduled_fire_encodes_shard("nightly", false));
}

#[test]
fn the_owning_shard_of_a_target_reads_the_id_or_hashes_the_key() {
    use crate::types::{ExecutionId, ExternalTarget};
    let router = router();
    let by_id = ExternalTarget::ExecutionId(ExecutionId::new_for_shard(s(3)));
    assert_eq!(external_target_owning_shard(&by_id, None), Some(s(3)));
    assert_eq!(
        external_target_owning_shard(&by_id, Some(&router)),
        Some(s(3))
    );
    let by_key = ExternalTarget::WorkflowId {
        workflow_name: "orders".to_string(),
        workflow_id: "order-7".to_string(),
    };
    assert_eq!(external_target_owning_shard(&by_key, None), None);
    assert_eq!(
        external_target_owning_shard(&by_key, Some(&router)),
        Some(router.pick_for_new_workflow("orders", "order-7"))
    );
}
