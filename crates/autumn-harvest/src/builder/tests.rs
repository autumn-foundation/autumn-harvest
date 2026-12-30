use super::build::{
    history_cap_preempts_continue_as_new, history_warning_precedes_continue_as_new,
};
use super::validate_activities::activities_without_timeout;
#[cfg(feature = "db")]
use super::validate_activities::warn_if_heartbeat_outruns_fleet_liveness;
use super::validate_workflows::{validate_retention_overrides, validate_workflow_duration_fields};
use super::worker_config::{dedup_shard_assignments, resolve_shard_assignments};
use super::*;
use crate::dag::DagBuilder;
use crate::info::{DagInfo, WorkflowInfo};
use crate::policy::Schedule;
use crate::types::ShardId;
use std::any::Any;

/// A no-op partition archiver for the build checks (issue #2009).
struct NullPartitionArchiver;

impl crate::partition_archive::PartitionArchiver for NullPartitionArchiver {
    fn put<'a>(
        &'a self,
        _key: &'a str,
        _bytes: Vec<u8>,
    ) -> crate::partition_archive::ArchiveIo<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    fn get<'a>(
        &'a self,
        _key: &'a str,
    ) -> crate::partition_archive::ArchiveIo<'a, Option<Vec<u8>>> {
        Box::pin(async { Ok(None) })
    }
}

/// A history archiver that accepts each document.
struct NullHistoryArchiver;

impl crate::retention::HistoryArchiver for NullHistoryArchiver {
    fn archive(
        &self,
        _doc: &crate::history_export::HistoryExportDocument,
    ) -> crate::retention::ArchiverFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// A backend that never builds reads the archiver before the build.
#[test]
fn the_history_archiver_is_readable_before_the_build() {
    assert!(
        HarvestBuilder::new()
            .configured_history_archiver()
            .is_none()
    );
    let builder = HarvestBuilder::new().history_archiver(NullHistoryArchiver);
    assert!(builder.configured_history_archiver().is_some());
}

/// A straggler delete removes orphan rows that no export holds, so the
/// build refuses both together (issue #2009).
#[test]
fn the_completion_settings_are_readable_before_the_build() {
    let trigger = crate::completion_trigger::CompletionTrigger::new("a", "b");
    let builder = HarvestBuilder::new()
        .completion_trigger(trigger.clone())
        .completion_callback_secret(b"key".to_vec())
        .completion_callback_allow_http(true);
    assert_eq!(builder.registered_completion_triggers(), [trigger]);
    let config = builder.completion_callback_config();
    assert!(config.allow_http);
    assert_eq!(
        config
            .secret
            .as_ref()
            .map(crate::completion_callback::CallbackSecret::as_bytes),
        Some(b"key".as_slice())
    );
}

#[test]
fn a_partition_archiver_with_straggler_deletes_fails_the_build() {
    let mut retention = RetentionConfig::with_max_age(std::time::Duration::from_secs(3600));
    retention.partitions.straggler_grace_secs = Some(3600);
    let Err(err) = HarvestBuilder::new()
        .retention(retention.clone())
        .partition_archiver(NullPartitionArchiver)
        .try_build()
    else {
        panic!("the build must refuse the pair");
    };
    assert!(
        matches!(&err, HarvestBuilderError::InvalidRetention(m) if m.contains("straggler_grace_secs")),
        "{err:?}"
    );

    let built = HarvestBuilder::new()
        .retention(retention)
        .try_build()
        .expect("straggler deletes alone still build");
    assert!(built.partition_archiver().is_none());

    let built = HarvestBuilder::new()
        .partition_archiver(NullPartitionArchiver)
        .try_build()
        .expect("an archiver alone builds");
    assert!(built.partition_archiver().is_some());
}

/// A duplicate shard fans the per-shard control loops out twice against
/// one database (issue #797). The two instances share one
/// `(scanner, shard)` tick series, so a healthy duplicate masks its wedged
/// twin.
#[test]
fn with_shard_assignments_drops_duplicate_shards() {
    let cfg = WorkerConfig::default().with_shard_assignments([
        ShardId::new(0),
        ShardId::new(1),
        ShardId::new(0),
    ]);
    assert_eq!(
        cfg.shard_assignments,
        vec![ShardId::new(0), ShardId::new(1)],
        "a repeated shard must not spawn a second set of control loops \
         against the same database",
    );
}

/// Ordering is a deliberate polling order, not an artifact — dedup must
/// not reorder the shards an operator listed.
#[test]
fn dedup_shard_assignments_preserves_first_occurrence_order() {
    let deduped = dedup_shard_assignments(vec![
        ShardId::new(2),
        ShardId::new(0),
        ShardId::new(2),
        ShardId::new(1),
        ShardId::new(0),
    ]);
    assert_eq!(
        deduped,
        vec![ShardId::new(2), ShardId::new(0), ShardId::new(1)],
    );
}

/// AC1 (issue #961): a worker with **no explicit** shard assignments must
/// cover every shard the process actually has a pool for, not just shard 0.
///
/// Before #961, `WorkerConfig::default().shard_assignments` was
/// `[ShardId::new(0)]`. A three-shard deployment that never called
/// `with_shard_assignments` then drained only shard 0. Workflows routed to
/// shards 1 and 2 sat permanently undispatched.
#[test]
fn resolve_shard_assignments_empty_covers_every_pool_shard() {
    let resolved = resolve_shard_assignments(
        Vec::new(),
        &[ShardId::new(0), ShardId::new(1), ShardId::new(2)],
    );
    assert_eq!(
        resolved,
        vec![ShardId::new(0), ShardId::new(1), ShardId::new(2)],
        "an unconfigured worker must auto-cover every shard it has a pool for",
    );
}

/// An explicit assignment is an operator decision and always wins — auto
/// resolution must never widen a deliberately narrowed worker (the
/// one-worker-process-per-shard deployment shape).
#[test]
fn resolve_shard_assignments_explicit_wins_over_pool() {
    let resolved = resolve_shard_assignments(
        vec![ShardId::new(1)],
        &[ShardId::new(0), ShardId::new(1), ShardId::new(2)],
    );
    assert_eq!(resolved, vec![ShardId::new(1)]);
}

/// Explicit assignments still go through dedup — a duplicate would fan the
/// per-shard control loops out twice against one database (issue #797).
#[test]
fn resolve_shard_assignments_dedups_explicit() {
    let resolved = resolve_shard_assignments(
        vec![ShardId::new(2), ShardId::new(0), ShardId::new(2)],
        &[ShardId::new(0), ShardId::new(1), ShardId::new(2)],
    );
    assert_eq!(resolved, vec![ShardId::new(2), ShardId::new(0)]);
}

/// **Issue #961.** With no sharded pool the resolver must PRESERVE the
/// empty list, never fabricate `[ShardId::new(0)]`.
///
/// A plain `DbPool` carries no shard number, so this worker does not know
/// which logical shard its database is. A claim of `[0]` is false whenever
/// the single/default shard has another number, because
/// `ShardRouter::new` accepts an arbitrary `default_shard`. Shard health
/// and queue coverage would then report no worker for the shard the
/// process drains. That is the write-side twin of the read-side bug issue
/// #1150 fixed. `shard_fanout::worker_covers_shard` normalizes the empty
/// legacy shape as "covers whatever shard this database is".
#[test]
fn resolve_shard_assignments_no_pool_preserves_the_empty_legacy_shape() {
    assert_eq!(
        resolve_shard_assignments(Vec::new(), &[]),
        Vec::<ShardId>::new(),
        "no pool means no shard identity; fabricating [0] would falsely \
         claim shard 0 on a deployment whose single shard is numbered \
         otherwise",
    );
}

/// AC7: a single-shard `ShardedDbPool` resolves to the same `[0]` a
/// pool-less deployment gets, so wiring `ShardedDbPool::single` in changes
/// nothing.
#[test]
fn resolve_shard_assignments_single_shard_pool_is_unchanged() {
    assert_eq!(
        resolve_shard_assignments(Vec::new(), &[ShardId::new(0)]),
        vec![ShardId::new(0)],
    );
}

/// Pool-derived shards are emitted in ascending shard order so the
/// round-robin poll order is deterministic across restarts.
#[test]
fn resolve_shard_assignments_pool_order_is_ascending() {
    let resolved = resolve_shard_assignments(Vec::new(), &[ShardId::new(5), ShardId::new(1)]);
    assert_eq!(resolved, vec![ShardId::new(1), ShardId::new(5)]);
}

/// `with_shard_assignments([])` must record "auto" (empty) rather than
/// coercing to `[0]` — coercion is what made a multi-shard worker silently
/// single-shard.
#[test]
fn with_shard_assignments_empty_records_auto_not_shard_zero() {
    let cfg = WorkerConfig::default().with_shard_assignments(Vec::<ShardId>::new());
    assert!(
        cfg.shard_assignments.is_empty(),
        "an empty assignment list means 'auto: cover every pool shard', \
         not 'shard 0 only'",
    );
}

/// The default config must also mean "auto", so an embedder that never
/// touches `shard_assignments` gets full coverage.
#[test]
fn default_worker_config_shard_assignments_are_auto() {
    assert_eq!(
        WorkerConfig::default().shard_assignments,
        [] as [crate::types::ShardId; 0]
    );
}

/// An all-duplicates list must still leave a usable assignment rather than
/// collapsing to empty and tripping the single-shard fallback.
#[test]
fn with_shard_assignments_keeps_one_entry_when_every_entry_is_the_same() {
    let cfg = WorkerConfig::default().with_shard_assignments([
        ShardId::new(3),
        ShardId::new(3),
        ShardId::new(3),
    ]);
    assert_eq!(cfg.shard_assignments, vec![ShardId::new(3)]);
}

fn fake_workflow_info() -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: crate::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: "test",
        module: "test",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,

        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

fn fake_dag_info() -> DagInfo {
    fn build(_dag: &mut DagBuilder) {}

    DagInfo {
        name: "daily_etl",
        module: "test",
        schedule: Some(Schedule::Manual),
        catchup: false,
        max_active_runs: 1,
        default_queue: Some("default"),
        builder: build,
        workflow_handler: None,
        jitter: ::std::time::Duration::ZERO,
        overlap_policy: crate::policy::OverlapPolicy::Skip,
        buffer_all_max: 100,
        owner: None,
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    }
}

#[cfg(feature = "unified-dag-execution")]
fn fake_unified_dag_info() -> DagInfo {
    fn build(_dag: &mut DagBuilder) {}

    DagInfo {
        name: "daily_etl",
        module: "test",
        schedule: Some(Schedule::Manual),
        catchup: false,
        max_active_runs: 1,
        default_queue: Some("default"),
        builder: build,
        workflow_handler: Some(|_ctx, input| Box::pin(async move { Ok(input) })),
        jitter: ::std::time::Duration::ZERO,
        overlap_policy: crate::policy::OverlapPolicy::Skip,
        buffer_all_max: 100,
        owner: None,
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    }
}

#[test]
fn harvest_builder_collects_workflows() {
    let builder = HarvestBuilder::new().workflows(vec![fake_workflow_info()]);
    assert_eq!(builder.workflow_count(), 1);
}

#[test]
fn workflow_infos_accessor_exposes_registered_infos_with_mcp_flag() {
    // Issue #597: the plugin's MCP tool generator reads registered
    // workflows (incl. the mcp flag) from the builder before startup.
    let builder = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info(), fake_workflow_info().with_mcp()]);
    let infos = builder.workflow_infos();
    assert_eq!(infos.len(), 2);
    assert!(!infos[0].mcp);
    assert!(infos[1].mcp);
}

#[test]
fn max_concurrent_claims_defaults_above_one_and_the_setter_overrides_it() {
    let config = WorkerConfig::default();
    assert_eq!(config.max_concurrent_claims, DEFAULT_MAX_CONCURRENT_CLAIMS);
    assert!(
        config.max_concurrent_claims > 1,
        "more than one claim in flight by default"
    );
    let serial = WorkerConfig::default().with_max_concurrent_claims(1);
    assert_eq!(serial.max_concurrent_claims, 1);
}

#[test]
fn claim_slots_are_off_by_default_and_zero_turns_them_off() {
    assert_eq!(WorkerConfig::default().claim_slots_per_shard, None);
    let capped = WorkerConfig::default().with_claim_slots_per_shard(4);
    assert_eq!(
        capped.claim_slots_per_shard.map(std::num::NonZeroU16::get),
        Some(4)
    );
    let off = capped.with_claim_slots_per_shard(0);
    assert_eq!(off.claim_slots_per_shard, None);
}

#[test]
fn claim_batch_max_is_on_by_default_and_one_row_is_off() {
    let rows = |config: WorkerConfig| config.claim_batch_max.map(std::num::NonZeroU8::get);
    assert_eq!(DEFAULT_CLAIM_BATCH_MAX, 8);
    assert_eq!(
        rows(WorkerConfig::default()),
        Some(DEFAULT_CLAIM_BATCH_MAX),
        "the batch claim is on by default"
    );
    assert_eq!(
        rows(WorkerConfig::default().with_claim_batch_max(4)),
        Some(4),
        "four keeps the earlier default"
    );
    assert_eq!(
        rows(WorkerConfig::default().with_claim_batch_max(2)),
        Some(2)
    );
    assert_eq!(rows(WorkerConfig::default().with_claim_batch_max(1)), None);
    assert_eq!(rows(WorkerConfig::default().with_claim_batch_max(0)), None);
    assert_eq!(
        rows(WorkerConfig::default().with_claim_batch_max(200)),
        Some(200),
        "the field keeps a value above 8, and a claim takes 8 rows at most"
    );
}

#[test]
fn the_lean_claim_is_on_by_default_and_the_switch_turns_it_off() {
    assert!(WorkerConfig::default().claim_lean);
    let off = WorkerConfig::default().with_claim_lean(false);
    assert!(!off.claim_lean);
    assert!(off.with_claim_lean(true).claim_lean);
}

#[test]
fn the_eager_start_is_on_by_default_and_the_switch_turns_it_off() {
    assert!(WorkerConfig::default().eager_activity_start);
    let off = WorkerConfig::default().with_eager_activity_start(false);
    assert!(!off.eager_activity_start);
    assert!(off.with_eager_activity_start(true).eager_activity_start);
}

#[test]
fn worker_heartbeat_interval_defaults_to_5s() {
    assert_eq!(
        WorkerConfig::default().worker_heartbeat_interval,
        Duration::from_secs(5)
    );
}

#[test]
fn worker_heartbeat_interval_zero_is_rejected() {
    let result = HarvestBuilder::new()
        .worker(WorkerConfig::default().with_worker_heartbeat_interval(Duration::ZERO))
        .try_build();
    assert!(
        matches!(result, Err(HarvestBuilderError::InvalidWorkerConfig(_))),
        "expected InvalidWorkerConfig but got {result:?}"
    );
}

/// Issue #2668: the database gauge samplers default to 15 s, not to
/// the 500 ms poll interval.
#[test]
fn gauge_sample_interval_defaults_to_15s() {
    assert_eq!(
        WorkerConfig::default().gauge_sample_interval,
        Duration::from_secs(15)
    );
    assert_eq!(DEFAULT_GAUGE_SAMPLE_INTERVAL, Duration::from_secs(15));
}

#[test]
fn with_gauge_sample_interval_sets_the_field() {
    let config = WorkerConfig::default().with_gauge_sample_interval(Duration::from_secs(60));
    assert_eq!(config.gauge_sample_interval, Duration::from_secs(60));
}

/// Issue #2668: a zero interval spins every gauge sampler, so the
/// builder rejects it.
#[test]
fn gauge_sample_interval_zero_is_rejected() {
    let result = HarvestBuilder::new()
        .worker(WorkerConfig::default().with_gauge_sample_interval(Duration::ZERO))
        .try_build();
    let Err(HarvestBuilderError::InvalidWorkerConfig(message)) = result else {
        panic!("expected InvalidWorkerConfig but got {result:?}");
    };
    assert!(
        message.contains("gauge_sample_interval"),
        "the error must name the knob: {message}"
    );
}

#[cfg(feature = "db")]
#[test]
fn slow_heartbeat_warns_but_never_blocks_the_build() {
    // The default cadence -- and anything up to the supported ceiling --
    // must stay silent, or the warning is noise operators learn to ignore.
    assert!(!warn_if_heartbeat_outruns_fleet_liveness(
        WorkerConfig::default().worker_heartbeat_interval
    ));
    assert!(!warn_if_heartbeat_outruns_fleet_liveness(
        crate::worker::MAX_SUPPORTED_HEARTBEAT_INTERVAL_FOR_FLEET_LIVENESS
    ));
    // One second past the ceiling is where a peer can start mistaking this
    // worker for a dead one.
    assert!(warn_if_heartbeat_outruns_fleet_liveness(
        crate::worker::MAX_SUPPORTED_HEARTBEAT_INTERVAL_FOR_FLEET_LIVENESS + Duration::from_secs(1)
    ));
    // Warn, never reject: an already-deployed slow fleet must keep booting.
    assert!(
        HarvestBuilder::new()
            .worker(
                WorkerConfig::default().with_worker_heartbeat_interval(Duration::from_secs(600))
            )
            .try_build()
            .is_ok(),
        "a slow heartbeat is a warning, not a build failure"
    );
}

#[test]
fn worker_config_default_queues() {
    let config = WorkerConfig::default();
    assert!(config.queues.contains(&"default".to_string()));
    assert!(config.notification_database_url.is_none());
}

#[test]
fn worker_config_builder_adds_queues() {
    let config = WorkerConfig::default().with_queues(["email-workers", "etl"]);
    assert!(config.queues.contains(&"email-workers".to_string()));
}

#[test]
fn with_slot_tuner_sets_config_and_default_is_none() {
    assert!(WorkerConfig::default().slot_tuner.is_none());

    let config =
        WorkerConfig::default().with_slot_tuner(crate::slot_tuner::SlotTunerConfig::new(5, 50));
    let tuner = config.slot_tuner.expect("slot_tuner must be set");
    assert_eq!(tuner.min_slots, 5);
    assert_eq!(tuner.max_slots, 50);
}

#[test]
fn worker_config_shard_notification_urls_default_empty() {
    let config = WorkerConfig::default();
    assert!(
        config.shard_notification_database_urls.is_empty(),
        "shard_notification_database_urls must default to empty"
    );
}

#[test]
fn worker_config_with_shard_notification_database_urls_sets_entries() {
    use crate::types::ShardId;
    let config = WorkerConfig::default().with_shard_notification_database_urls([
        (ShardId::new(0), "postgres://host0/harvest"),
        (ShardId::new(1), "postgres://host1/harvest"),
    ]);
    assert_eq!(config.shard_notification_database_urls.len(), 2);
    assert_eq!(
        config.shard_notification_database_urls[0].0,
        ShardId::new(0)
    );
    assert_eq!(
        config.shard_notification_database_urls[1].0,
        ShardId::new(1)
    );
}

#[test]
fn worker_config_default_enables_sticky_routing_with_a_5s_fallback() {
    let config = WorkerConfig::default();
    assert_eq!(DEFAULT_STICKY_TIMEOUT, Duration::from_secs(5));
    assert_eq!(
        config.sticky_timeout, DEFAULT_STICKY_TIMEOUT,
        "sticky routing must be on by default (issue #1798)"
    );
}

#[test]
fn worker_config_default_max_pause_duration_is_24h() {
    let config = WorkerConfig::default();
    assert_eq!(
        config.max_workflow_pause_duration,
        Duration::from_hours(24),
        "bounded-pause ceiling must default to 24 hours"
    );
}

#[test]
fn worker_config_with_max_pause_duration_overrides() {
    let config = WorkerConfig::default().with_max_workflow_pause_duration(Duration::from_secs(60));
    assert_eq!(config.max_workflow_pause_duration, Duration::from_secs(60));
}

#[test]
fn worker_config_with_empty_queues_clears_list() {
    let config = WorkerConfig::default().with_queues(Vec::<&str>::new());
    assert_eq!(config.queues, [] as [std::string::String; 0]);
}

#[test]
fn worker_config_builder_sets_notification_database_url() {
    let config =
        WorkerConfig::default().with_notification_database_url("postgres://localhost/test");
    assert_eq!(
        config.notification_database_url.as_deref(),
        Some("postgres://localhost/test")
    );
}

#[test]
fn harvest_builder_collects_dags() {
    let builder = HarvestBuilder::new().dags(vec![fake_dag_info()]);
    assert_eq!(builder.dag_count(), 1);
}

/// A DAG whose definition does not compile fails `try_build`. The other
/// DAG validators skip such a definition, so without this check a cycle
/// passed the build and surfaced only at run time.
#[test]
fn a_cyclic_dag_is_rejected_by_the_builder() {
    fn forward() {}

    let cyclic_dag = DagInfo {
        name: "cyclic_dag",
        module: "test",
        schedule: None,
        catchup: false,
        max_active_runs: 1,
        default_queue: None,
        builder: |dag: &mut DagBuilder| {
            let node = dag.activity(forward);
            let same = node.clone();
            let _ = node.upstream(&same);
        },
        workflow_handler: Some(|_ctx, input| Box::pin(async move { Ok(input) })),
        jitter: ::std::time::Duration::ZERO,
        overlap_policy: crate::policy::OverlapPolicy::Skip,
        buffer_all_max: 100,
        owner: None,
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    };

    let err = HarvestBuilder::new()
        .dags(vec![cyclic_dag])
        .try_build()
        .expect_err("a cyclic DAG must be rejected");
    assert!(
        matches!(
            err,
            HarvestBuilderError::InvalidDagDefinition { ref dag, .. } if dag == "cyclic_dag"
        ),
        "the rejection must name the DAG, got: {err:?}"
    );
}

// ── Issue #780 — declarative DAG node compensation validations ──────────

/// T6 — a compensator that resolves to a **local** activity is rejected by
/// `validate_dags_do_not_use_local_activities`. A compensator is dispatched
/// through the ordinary DAG activity-queue lowering (`execute_activity_raw_with_opts`),
/// exactly like a forward node, so a local activity is just as invalid there.
/// The error must name the COMPENSATOR (not the forward node that declares it).
#[test]
fn local_activity_compensator_is_rejected_by_the_builder() {
    fn forward() {}

    let dag_with_local_compensator = DagInfo {
        name: "etl_with_local_comp",
        module: "test",
        schedule: None,
        catchup: false,
        max_active_runs: 1,
        default_queue: None,
        builder: |dag: &mut DagBuilder| {
            let _node = dag.activity(forward).compensate_named("undo_forward");
        },
        // Unified, so the classic-DAG compensation guard (T7) cannot fire
        // first and mask the local-activity rejection under test.
        workflow_handler: Some(|_ctx, input| Box::pin(async move { Ok(input) })),
        jitter: ::std::time::Duration::ZERO,
        overlap_policy: crate::policy::OverlapPolicy::Skip,
        buffer_all_max: 100,
        owner: None,
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    };

    let result = HarvestBuilder::new()
        .dags(vec![dag_with_local_compensator])
        .activities(vec![make_local_activity("undo_forward", None)])
        .try_build();

    let err = result.expect_err("a local-activity compensator must be rejected");
    assert!(
        matches!(
            err,
            HarvestBuilderError::LocalActivityInDag { ref activity, ref dag }
                if activity == "undo_forward" && dag == "etl_with_local_comp"
        ),
        "the rejection must name the compensator and its DAG, got: {err:?}"
    );
}

/// T7 — a **classic** (non-unified) DAG (`workflow_handler: None`) that
/// declares a compensator is rejected at `try_build`. Compensation lowers
/// onto the unified workflow-handler path (`run_unified_dag`'s terminal
/// unwind via `Saga`). The classic DAG executor has no unwind step, so the
/// compensator would silently never run. Mirrors
/// `DagSignalGateRequiresUnifiedExecution` (issue #746).
#[test]
fn classic_dag_with_a_compensator_is_rejected() {
    fn forward() {}

    let classic_compensated_dag = DagInfo {
        name: "classic_compensated_dag",
        module: "test",
        schedule: None,
        catchup: false,
        max_active_runs: 1,
        default_queue: None,
        builder: |dag: &mut DagBuilder| {
            let _node = dag.activity(forward).compensate_named("undo_forward");
        },
        // The unified-vs-classic discriminator.
        workflow_handler: None,
        jitter: ::std::time::Duration::ZERO,
        overlap_policy: crate::policy::OverlapPolicy::Skip,
        buffer_all_max: 100,
        owner: None,
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    };

    let result = HarvestBuilder::new()
        .dags(vec![classic_compensated_dag])
        .try_build();

    let err = result.expect_err("a classic DAG with a compensator must be rejected");
    assert!(
        matches!(
            err,
            HarvestBuilderError::DagCompensationRequiresUnifiedExecution {
                ref dag,
                ref task,
                ref compensate,
            } if dag == "classic_compensated_dag"
                && task == "forward"
                && compensate == "undo_forward"
        ),
        "the rejection must name the DAG, the node, and the compensator, got: {err:?}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains("classic_compensated_dag") && msg.contains("undo_forward"),
        "the message must name the DAG and the compensator, got: {msg}"
    );
}

#[cfg(feature = "unified-dag-execution")]
#[test]
fn harvest_builder_rejects_workflow_schedule_targeting_auto_registered_dag_name() {
    let result = HarvestBuilder::new()
        .dags(vec![fake_unified_dag_info()])
        .workflow_schedule(WorkflowSchedule::new(
            "daily_etl",
            Schedule::Interval(Duration::from_secs(60)),
        ))
        .try_build();

    let err = result.unwrap_err();
    assert!(matches!(
        err,
        HarvestBuilderError::InvalidWorkflowSchedule {
            ref workflow_name,
            ..
        } if workflow_name == "daily_etl"
    ));
    assert!(
        err.to_string().contains("auto-registered DAG"),
        "error should explain the DAG/workflow schedule collision: {err}"
    );
}

#[test]
fn harvest_builder_rejects_subsecond_workflow_schedule() {
    // Issue #1967: the stored form would drop the fraction.
    let err = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .workflow_schedule(WorkflowSchedule::new(
            "test",
            Schedule::Interval(Duration::from_millis(500)),
        ))
        .try_build()
        .unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::InvalidWorkflowSchedule { ref workflow_name, ref reason }
                if workflow_name == "test" && reason.contains("whole number of seconds")
        ),
        "got: {err:?}"
    );
}

#[test]
fn harvest_builder_rejects_workflow_schedule_over_the_interval_cap() {
    // Adding this period to a timestamp overflows the timestamp range (issue #2048).
    let err = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .workflow_schedule(WorkflowSchedule::new(
            "test",
            Schedule::Interval(Duration::from_hours(2_500_000_000_000)),
        ))
        .try_build()
        .unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::InvalidWorkflowSchedule { ref workflow_name, ref reason }
                if workflow_name == "test" && reason.contains("must not exceed")
        ),
        "got: {err:?}"
    );
}

#[test]
fn harvest_builder_rejects_dag_schedule_over_the_interval_cap() {
    // The DAG path has its own validation call (issue #2048).
    let dag = DagInfo {
        schedule: Some(Schedule::Interval(Duration::from_hours(2_500_000_000_000))),
        ..fake_dag_info()
    };
    let err = HarvestBuilder::new()
        .dags(vec![dag])
        .try_build()
        .unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::InvalidWorkflowSchedule { ref workflow_name, ref reason }
                if workflow_name == "daily_etl" && reason.contains("must not exceed")
        ),
        "got: {err:?}"
    );
}

#[test]
fn harvest_builder_build_registers_shared_state() {
    let built = HarvestBuilder::new().state(String::from("hello")).build();

    assert_eq!(built.workflow_count(), 0);
    assert_eq!(built.activity_count(), 0);
    assert_eq!(built.dag_count(), 0);
    assert_eq!(built.state::<String>(), Some(&String::from("hello")));
    assert!(built.state::<u64>().is_none());
}

#[test]
fn harvest_builder_build_defaults_telemetry_to_noop() {
    let built = HarvestBuilder::new().build();
    // Default is a safe no-op: capturing yields nothing.
    assert!(built.telemetry().capture_trace_context().is_none());
}

#[test]
fn harvest_builder_defaults_history_guardrails() {
    let built = HarvestBuilder::new().build();
    let policy = built.history_policy();

    assert_eq!(policy.continue_as_new_threshold(), 10_000);
    // Issue #1804: both hard caps are on by default.
    assert_eq!(policy.event_hard_cap(), Some(50_000));
    assert_eq!(policy.byte_hard_cap(), Some(50 * 1024 * 1024));
}

#[test]
fn harvest_builder_history_caps_accept_explicit_unlimited() {
    // Issue #1804: an explicit "unlimited" turns each default cap off.
    let built = HarvestBuilder::new()
        .history_event_hard_cap_unlimited()
        .history_byte_hard_cap_unlimited()
        .build();
    let policy = built.history_policy();
    assert_eq!(policy.event_hard_cap(), None);
    assert_eq!(policy.byte_hard_cap(), None);
}

#[test]
fn history_cap_preempts_continue_as_new_only_at_or_below_the_threshold() {
    let policy = WorkflowHistoryPolicy::default();
    assert!(!history_cap_preempts_continue_as_new(policy));
    assert!(history_cap_preempts_continue_as_new(
        policy.with_continue_as_new_threshold(50_000)
    ));
    assert!(!history_cap_preempts_continue_as_new(
        policy
            .with_continue_as_new_threshold(60_000)
            .without_event_hard_cap()
    ));
}

#[test]
fn history_warning_precedes_continue_as_new_at_or_below_the_threshold() {
    let policy = WorkflowHistoryPolicy::default();
    // Defaults: the warning at 10,240 sits above the 10,000 threshold.
    assert!(!history_warning_precedes_continue_as_new(policy));
    // A tie precedes. The advisory turns true only past the threshold.
    assert!(history_warning_precedes_continue_as_new(
        policy.with_history_bloat_warn_fraction(0.2)
    ));
    // Cap 20,000 warns at 4,096, below the 10,000 threshold.
    assert!(history_warning_precedes_continue_as_new(
        policy.with_event_hard_cap(20_000)
    ));
    assert!(!history_warning_precedes_continue_as_new(
        policy
            .with_event_hard_cap(20_000)
            .with_history_bloat_warn_fraction(0.75)
    ));
}

#[test]
fn harvest_builder_accepts_history_byte_hard_cap_override() {
    let built = HarvestBuilder::new().history_byte_hard_cap(4_096).build();
    assert_eq!(built.history_policy().byte_hard_cap(), Some(4_096));
}

#[test]
fn harvest_builder_accepts_history_guardrail_overrides() {
    let built = HarvestBuilder::new()
        .history_continue_as_new_threshold(128)
        .history_event_hard_cap(256)
        .build();
    let policy = built.history_policy();

    assert_eq!(policy.continue_as_new_threshold(), 128);
    assert_eq!(policy.event_hard_cap(), Some(256));
}

#[test]
fn harvest_builder_accepts_deadline_fraction_override() {
    // Issue #772: the deadline-aware continue-as-new fraction is
    // configurable and clamped into [0.0, 1.0].
    let built = HarvestBuilder::new()
        .history_continue_as_new_deadline_fraction(0.6)
        .build();
    let policy = built.history_policy();
    assert!((policy.continue_as_new_deadline_fraction() - 0.6).abs() < f64::EPSILON);

    let clamped = HarvestBuilder::new()
        .history_continue_as_new_deadline_fraction(2.0)
        .build();
    assert!(
        (clamped.history_policy().continue_as_new_deadline_fraction() - 1.0).abs() < f64::EPSILON
    );
}

#[test]
fn harvest_builder_accepts_history_bloat_warn_fraction_override() {
    // Issue #704: the operator early-warning soft-threshold fraction is
    // configurable. It is clamped into
    // [0.0, MAX_HISTORY_BLOAT_WARN_FRACTION], strictly below 1.0, unlike
    // the sibling deadline-fraction override above (PR #1139). The
    // hard-cap force-fail check in worker.rs always wins the race against
    // a warn threshold of exactly the cap. So this API must never reach a
    // fraction of 1.0.
    let built = HarvestBuilder::new()
        .history_bloat_warn_fraction(0.5)
        .build();
    let policy = built.history_policy();
    assert!((policy.history_bloat_warn_fraction() - 0.5).abs() < f64::EPSILON);

    let clamped = HarvestBuilder::new()
        .history_bloat_warn_fraction(2.0)
        .build();
    assert!(clamped.history_policy().history_bloat_warn_fraction() < 1.0);
    assert!(
        (clamped.history_policy().history_bloat_warn_fraction()
            - crate::context::MAX_HISTORY_BLOAT_WARN_FRACTION)
            .abs()
            < f64::EPSILON
    );

    // Exactly 1.0 must ALSO clamp strictly below 1.0 -- it is the one
    // value that would otherwise silently disable the signal.
    let exactly_one = HarvestBuilder::new()
        .history_bloat_warn_fraction(1.0)
        .build();
    assert!(exactly_one.history_policy().history_bloat_warn_fraction() < 1.0);

    // 0.0 explicitly disables the signal (AC4).
    let disabled = HarvestBuilder::new()
        .history_bloat_warn_fraction(0.0)
        .build();
    assert!(
        disabled
            .history_policy()
            .history_bloat_warn_fraction()
            .abs()
            < f64::EPSILON
    );
}

#[cfg(feature = "db")]
#[test]
fn harvest_builder_passes_history_policy_to_worker_registry() {
    // `into_worker_parts` unconditionally writes the process-global
    // start-idempotency sweep window; serialize against the sibling
    // `into_worker_parts_installs_configured_start_idempotency_purge_window`
    // test, which reads that global back (issue #808 / #620).
    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let built = HarvestBuilder::new()
        .history_continue_as_new_threshold(9)
        .history_event_hard_cap(11)
        .build();

    let (registry, _dags, _workflow_schedules, _worker_config) = built.into_worker_parts();

    assert_eq!(registry.history_policy().continue_as_new_threshold(), 9);
    assert_eq!(registry.history_policy().event_hard_cap(), Some(11));
}

// Issue #620: the two `into_worker_parts*` hunks copy the builder-level
// activity defaults out of `WorkerConfig` and into the `HandlerRegistry`.
// Every other #620 test injects them through
// `HandlerRegistry::with_activity_defaults` and bypasses those hunks. So
// this test drives the REAL public entry point
// (`WorkerConfig::with_default_*` -> `.worker(..)` -> `.build()` ->
// `.into_worker_parts()`). It asserts that the registry carries the
// configured floor. Without the wiring hunks the registry reports `None`.
#[cfg(feature = "db")]
#[test]
fn harvest_builder_wires_activity_defaults_into_worker_registry() {
    use crate::policy::RetryPolicy;

    // `into_worker_parts` unconditionally writes the process-global
    // start-idempotency sweep window; serialize against the sibling
    // `into_worker_parts_installs_configured_start_idempotency_purge_window`
    // test, which reads that global back (issue #808 / #620).
    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let built = HarvestBuilder::new()
        .worker(
            WorkerConfig::default()
                .with_default_activity_retry_policy(RetryPolicy::fixed(
                    7,
                    Duration::from_millis(25),
                ))
                .with_default_activity_start_to_close(Duration::from_secs(42)),
        )
        .build();

    let (registry, _dags, _workflow_schedules, _worker_config) = built.into_worker_parts();

    assert_eq!(
        registry
            .default_activity_retry_policy()
            .as_ref()
            .map(|p| p.max_attempts),
        Some(7),
        "the builder-level default retry policy must be wired into the registry"
    );
    assert_eq!(
        registry.default_activity_start_to_close(),
        Some(Duration::from_secs(42)),
        "the builder-level default start_to_close must be wired into the registry"
    );
}

// Issue #620: the `into_worker_parts_with_extra_state` hunk is a distinct
// code path (used by the plugin's extra-state runner); assert it wires the
// same floor. An empty extra-state map is the minimal input.
#[cfg(feature = "db")]
#[test]
fn harvest_builder_extra_state_wires_activity_defaults_into_worker_registry() {
    use crate::policy::RetryPolicy;

    // `into_worker_parts_with_extra_state` unconditionally writes the
    // process-global start-idempotency sweep window; serialize against the
    // sibling
    // `into_worker_parts_installs_configured_start_idempotency_purge_window`
    // test, which reads that global back (issue #808 / #620).
    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let built = HarvestBuilder::new()
        .worker(
            WorkerConfig::default()
                .with_default_activity_retry_policy(RetryPolicy::fixed(
                    6,
                    Duration::from_millis(15),
                ))
                .with_default_activity_start_to_close(Duration::from_secs(17)),
        )
        .build();

    let (registry, _dags, _workflow_schedules, _worker_config) =
        built.into_worker_parts_with_extra_state(crate::context::SharedStateMap::new());

    assert_eq!(
        registry
            .default_activity_retry_policy()
            .as_ref()
            .map(|p| p.max_attempts),
        Some(6),
    );
    assert_eq!(
        registry.default_activity_start_to_close(),
        Some(Duration::from_secs(17)),
    );
}

// Issue #744: the two `into_worker_parts*` hunks must also copy the
// builder-level `retry_after_ceiling` out of `WorkerConfig` into the
// `HandlerRegistry`. So the worker's next-retry-delay computation sees the
// operator-configured ceiling, not a hardcoded default.
#[cfg(feature = "db")]
#[test]
fn harvest_builder_wires_retry_after_ceiling_into_worker_registry() {
    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let built = HarvestBuilder::new()
        .worker(WorkerConfig::default().with_retry_after_ceiling(Duration::from_secs(123)))
        .build();

    let (registry, _dags, _workflow_schedules, _worker_config) = built.into_worker_parts();

    assert_eq!(
        registry.retry_after_ceiling,
        Duration::from_secs(123),
        "the builder-configured retry_after ceiling must be wired into the registry"
    );
}

#[cfg(feature = "db")]
#[test]
fn harvest_builder_extra_state_wires_retry_after_ceiling_into_worker_registry() {
    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let built = HarvestBuilder::new()
        .worker(WorkerConfig::default().with_retry_after_ceiling(Duration::from_secs(77)))
        .build();

    let (registry, _dags, _workflow_schedules, _worker_config) =
        built.into_worker_parts_with_extra_state(crate::context::SharedStateMap::new());

    assert_eq!(registry.retry_after_ceiling, Duration::from_secs(77));
}

/// The worker registry enforces the configured retry budget (issue #1793).
#[cfg(feature = "db")]
#[test]
fn harvest_builder_wires_retry_budget_into_worker_registry() {
    use crate::policy::RetryBudgetPolicy;
    use crate::retry_budget::RetryBudgetConfig;

    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let config = RetryBudgetConfig::default()
        .with_activity("charge_card", Some(RetryBudgetPolicy::new(0.5, 3.0, 0.0)))
        .with_activity("send_email", None);
    let built = HarvestBuilder::new()
        .worker(WorkerConfig::default().with_retry_budget(config.clone()))
        .build();
    let (registry, _dags, _schedules, _worker_config) = built.into_worker_parts();
    assert_eq!(registry.retry_budgets().config(), &config);

    let built = HarvestBuilder::new()
        .worker(WorkerConfig::default().with_retry_budget(config.clone()))
        .build();
    let (registry, _dags, _schedules, _worker_config) =
        built.into_worker_parts_with_extra_state(crate::context::SharedStateMap::new());
    assert_eq!(registry.retry_budgets().config(), &config);
}

/// The worker registry enforces the configured adaptive limit (issue
/// #1836).
#[cfg(feature = "db")]
#[test]
fn harvest_builder_wires_adaptive_limit_into_worker_registry() {
    use crate::adaptive_limit::AdaptiveLimitConfig;
    use crate::policy::AdaptiveLimitPolicy;

    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let config = AdaptiveLimitConfig::disabled()
        .with_activity("charge_card", Some(AdaptiveLimitPolicy::new(2, 32)));
    let built = HarvestBuilder::new()
        .worker(WorkerConfig::default().with_adaptive_limit(config.clone()))
        .build();
    let (registry, _dags, _schedules, _worker_config) = built.into_worker_parts();
    assert_eq!(registry.adaptive_limits().config(), &config);

    let built = HarvestBuilder::new()
        .worker(WorkerConfig::default().with_adaptive_limit(config.clone()))
        .build();
    let (registry, _dags, _schedules, _worker_config) =
        built.into_worker_parts_with_extra_state(crate::context::SharedStateMap::new());
    assert_eq!(registry.adaptive_limits().config(), &config);
}

/// The worker registry holds the configured cost hold (autumn#1720).
#[cfg(feature = "db")]
#[test]
fn harvest_builder_wires_cost_hold_into_worker_registry() {
    use crate::cost_hold::CostHold;

    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let built = HarvestBuilder::new()
        .activities(vec![make_activity("train_model", None, None)])
        .worker(WorkerConfig::default().with_cost_hold(CostHold::new(|| true, ["train_model"])))
        .try_build()
        .expect("a remote activity can be held");
    let (registry, _dags, _schedules, _worker_config) = built.into_worker_parts();
    let hold = registry.cost_hold().expect("the registry keeps the hold");
    assert_eq!(hold.activities(), ["train_model".to_owned()]);
    assert!(hold.holds());

    let built = HarvestBuilder::new().build();
    let (registry, _dags, _schedules, _worker_config) = built.into_worker_parts();
    assert!(registry.cost_hold().is_none(), "no hold by default");
}

/// A local activity runs inline, so a cost hold cannot defer it
/// (autumn#1720).
#[test]
fn try_build_rejects_a_cost_hold_on_a_local_activity() {
    use crate::cost_hold::CostHold;

    let result = HarvestBuilder::new()
        .activities(vec![make_local_activity("inline_step", None)])
        .worker(WorkerConfig::default().with_cost_hold(CostHold::new(|| true, ["inline_step"])))
        .try_build();
    let Err(HarvestBuilderError::InvalidWorkerConfig(message)) = result else {
        panic!("a local activity in a cost hold must fail the build");
    };
    assert!(
        message.contains("local activity 'inline_step'"),
        "{message}"
    );
}

/// The cost hold is off by default (autumn#1720).
#[test]
fn worker_config_cost_hold_is_off_by_default() {
    assert!(WorkerConfig::default().cost_hold.is_none());
}

/// The adaptive limit is off by default (issue #1836).
#[test]
fn worker_config_adaptive_limit_is_off_by_default() {
    let config = WorkerConfig::default();
    assert_eq!(config.adaptive_limit.default_policy(), None);
    assert!(config.adaptive_limit.overrides().is_empty());
}

/// The retry budget is on by default (issue #1793).
#[test]
fn worker_config_retry_budget_is_on_by_default() {
    let config = WorkerConfig::default();
    assert_eq!(
        config.retry_budget.default_policy(),
        Some(crate::policy::RetryBudgetPolicy::default())
    );
}

#[test]
fn harvest_builder_telemetry_override_is_propagated() {
    use crate::telemetry::{TelemetryConfig, TraceContextCarrier, TraceContextPropagator};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct StubProp {
        captured: AtomicUsize,
    }
    impl TraceContextPropagator for StubProp {
        fn capture(&self) -> Option<TraceContextCarrier> {
            self.captured.fetch_add(1, Ordering::SeqCst);
            Some(TraceContextCarrier::from_traceparent("00-f00-b44-01"))
        }
        fn install(&self, _carrier: &TraceContextCarrier) -> Box<dyn Any + Send> {
            Box::new(())
        }
    }

    let prop = std::sync::Arc::new(StubProp::default());
    let built = HarvestBuilder::new()
        .telemetry(TelemetryConfig::builder().propagator(prop.clone()).build())
        .build();

    assert_eq!(prop.captured.load(Ordering::SeqCst), 0);
    let carrier = built.telemetry().capture_trace_context().unwrap();
    assert_eq!(carrier.traceparent.as_deref(), Some("00-f00-b44-01"));
    assert_eq!(prop.captured.load(Ordering::SeqCst), 1);
}

#[cfg(feature = "db")]
#[test]
fn built_harvest_into_worker_parts_preserves_shared_state() {
    // `into_worker_parts` unconditionally writes the process-global
    // start-idempotency sweep window; serialize against the sibling
    // `into_worker_parts_installs_configured_start_idempotency_purge_window`
    // test, which reads that global back (issue #808 / #620).
    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let built = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .activities(vec![ActivityInfo {
            name: "test_activity",
            module: "test",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            is_local: false,
            max_input_bytes: None,
            max_result_bytes: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            requires: None,
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            input_schema: None,
            output_schema: None,
        }])
        .state(String::from("haunted"))
        .build();

    let (registry, _dags, _workflow_schedules, worker_config) = built.into_worker_parts();

    assert_eq!(registry.state::<String>(), Some(&String::from("haunted")));
    assert!(worker_config.queues.contains(&"default".to_string()));
}

/// The worker has exactly ONE codec registry, and it is the handler
/// registry's (issues #948, #1243).
///
/// There were briefly two: `WorkerRuntimeConfig::payload_codecs` drove the
/// re-encryption sweep while `HandlerRegistry::payload_codecs` drove writes
/// and replay, and `Worker::new` reconciled nothing. A codec on the handler
/// registry alone silently disabled rotation. A codec on the config alone
/// let the sweep rewrite ciphertext that replay could not then read.
/// Workflow code then saw raw envelope data. Neither failure is loud.
///
/// The config field is gone, so the two cannot disagree by construction.
/// This pins that the builder's codecs reach the registry, which is now the
/// single source for both responsibilities.
#[cfg(feature = "db")]
#[test]
fn the_builder_installs_one_codec_registry_on_the_handler_registry() {
    use crate::payload_codec::IdentityCodec;

    let built = HarvestBuilder::new()
        .payload_codec_key("k1", IdentityCodec)
        .build();

    let (registry, _dags, _schedules, _worker_config) = built.into_worker_parts();
    assert!(
        registry
            .payload_codecs()
            .registered_key_ids()
            .contains(&"k1".to_string()),
        "the builder's registry must reach the handler registry, which is \
         what the sweep, the writes and replay all read"
    );
}

/// The AEAD builder hook registers the codec under its own key id
/// (issue #1825).
#[test]
fn aead_payload_codec_key_registers_under_the_codec_key_id() {
    use crate::aead_codec::{AEAD_CODEC_ID, AeadCodec, DataKey};

    let codec = AeadCodec::new("2026-10", &DataKey::generate()).expect("codec");
    let builder = HarvestBuilder::new().aead_payload_codec_key(codec);
    let codecs = builder.payload_codecs();
    assert_eq!(codecs.active_key_id(), "2026-10");
    assert_eq!(
        codecs.codec_for_key("2026-10").map(|c| c.codec_id()),
        Some(AEAD_CODEC_ID)
    );
}

/// A duplicate AEAD key id must not boot (issue #1825).
#[test]
#[should_panic(expected = "invalid AEAD payload codec key")]
fn aead_payload_codec_key_panics_on_a_duplicate_key_id() {
    use crate::aead_codec::{AeadCodec, DataKey};

    let first = AeadCodec::new("k1", &DataKey::generate()).expect("codec");
    let second = AeadCodec::new("k1", &DataKey::generate()).expect("codec");
    let _ = HarvestBuilder::new()
        .aead_payload_codec_key(first)
        .aead_payload_codec_key(second);
}

/// Both worker-parts hops must thread the configured durable-log policy
/// into the `HandlerRegistry` (issue #790).
///
/// The registry's `workflow_log_policy` is the ONLY input the executor
/// reads to decide whether `ctx.log_*` pushes a `RecordLog` command. So a
/// dropped hop silently turns the feature off for every deployment that
/// configured it. The worker runs, and the workflow logs to `tracing` as
/// before, but nothing is ever persisted.
/// Deleting either `.with_workflow_log_policy(...)` line must fail here.
///
/// `into_worker_parts_with_extra_state` is covered too because it is the hop
/// the plugin (and any app registering extra shared state) actually takes.
#[cfg(feature = "db")]
#[test]
fn both_worker_parts_hops_thread_the_workflow_log_policy() {
    // Distinct from the defaults (1_000 / 4_096) so a hop that silently
    // substitutes `WorkflowLogPolicy::default()` also fails.
    let policy = crate::context::WorkflowLogPolicy::default()
        .with_max_lines(7)
        .with_max_message_bytes(64);

    let built = HarvestBuilder::new()
        .workflow_log_persistence(policy)
        .build();
    let (registry, _dags, _ws, _wc) = built.into_worker_parts();
    let threaded = registry
        .workflow_log_policy
        .expect("into_worker_parts must thread the configured log policy");
    assert_eq!(threaded.max_lines(), 7);
    assert_eq!(threaded.max_message_bytes(), 64);

    let built = HarvestBuilder::new()
        .workflow_log_persistence(policy)
        .build();
    let (registry, _dags, _ws, _wc) =
        built.into_worker_parts_with_extra_state(crate::context::SharedStateMap::new());
    let threaded = registry
        .workflow_log_policy
        .expect("into_worker_parts_with_extra_state must thread the configured log policy");
    assert_eq!(threaded.max_lines(), 7);
    assert_eq!(threaded.max_message_bytes(), 64);
}

/// AC6: with no policy configured the registry carries `None`, so the
/// executor never even constructs the durable sink and `ctx.logger()` is
/// byte-for-byte pre-#790.
#[cfg(feature = "db")]
#[test]
fn worker_parts_carry_no_log_policy_unless_it_is_configured() {
    let (registry, _dags, _ws, _wc) = HarvestBuilder::new().build().into_worker_parts();
    assert!(
        registry.workflow_log_policy.is_none(),
        "the durable log sink must be OFF unless explicitly configured"
    );
}

/// The core worker build path (`into_worker_parts`) must install the
/// configured start-idempotency retention window into the process-global
/// sweep static (issue #808). The standalone `HarvestRunner` worker reaches
/// it through `into_worker_parts_with_extra_state`. Without it, a split
/// web/worker deployment runs the sweep with the DEFAULT 24h window. The
/// web app's reserve honors a custom window. So the sweep deletes a claim
/// that the reserve still considers live, and a same-key retry
/// double-starts.
#[cfg(feature = "db")]
#[test]
fn into_worker_parts_installs_configured_start_idempotency_purge_window() {
    // Serialize against the sibling `purge_window_precision_and_clamping`
    // test, which mutates the same process-global static.
    let _guard = crate::start_idempotency::PURGE_WINDOW_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    // Start from a known baseline distinct from the custom value below.
    crate::start_idempotency::set_purge_window_secs(
        crate::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW,
    );

    // A custom window distinct from the 24h default and the sibling test's
    // values (7200s / 1.5s) so a stale/default read fails loudly.
    let custom = Duration::from_hours(72);
    let built = HarvestBuilder::new()
        .start_idempotency_window(custom)
        .build();
    assert_eq!(built.start_idempotency_window, custom);

    let (_registry, _dags, _ws, _wc) = built.into_worker_parts();

    assert!(
        (crate::start_idempotency::purge_window_secs() - custom.as_secs_f64()).abs() < 1e-9,
        "into_worker_parts must install the configured start-idempotency \
         sweep window (expected {}s, got {}s)",
        custom.as_secs_f64(),
        crate::start_idempotency::purge_window_secs(),
    );

    // Restore the default so ordering-independent test runs do not leak state.
    crate::start_idempotency::set_purge_window_secs(
        crate::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW,
    );
}

#[test]
#[should_panic(expected = "queue name cannot be empty")]
fn worker_config_with_empty_queue_name_panics() {
    let _config = WorkerConfig::default().with_queues(["", "default"]);
}

#[test]
fn worker_config_with_empty_iterator_clears_queues() {
    let config = WorkerConfig::default().with_queues(Vec::<&str>::new());
    assert_eq!(config.queues, [] as [std::string::String; 0]);
}

fn make_activity(
    name: &'static str,
    max_concurrent: Option<u32>,
    key: Option<&'static str>,
) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent,
        concurrency_key: key,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    }
}

fn make_local_activity(name: &'static str, start_to_close: Option<Duration>) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "test",
        default_retry_policy: None,
        default_start_to_close: start_to_close,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        is_local: true,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    }
}

#[test]
fn builder_accepts_matching_concurrency_key_caps() {
    let result = HarvestBuilder::new()
        .activities(vec![
            make_activity("act_a", Some(5), Some("stripe")),
            make_activity("act_b", Some(5), Some("stripe")),
        ])
        .try_build();
    assert!(result.is_ok());
}

#[test]
fn builder_rejects_mismatched_concurrency_key_caps() {
    let result = HarvestBuilder::new()
        .activities(vec![
            make_activity("act_a", Some(5), Some("stripe")),
            make_activity("act_b", Some(10), Some("stripe")),
        ])
        .try_build();
    let err = result.unwrap_err();
    assert!(matches!(
        err,
        HarvestBuilderError::ConcurrencyKeyMismatch { ref key, .. } if key == "stripe"
    ));
    assert!(err.to_string().contains("stripe"));
}

#[test]
fn builder_accepts_activities_without_concurrency_key() {
    let result = HarvestBuilder::new()
        .activities(vec![
            make_activity("act_a", None, None),
            make_activity("act_b", Some(3), Some("sendgrid")),
        ])
        .try_build();
    assert!(result.is_ok());
}

#[test]
fn builder_rejects_concurrency_key_without_cap() {
    // concurrency_key set but max_concurrent omitted — the cap predicate
    // would silently never fire (NULL cap bypasses the saturation check).
    let result = HarvestBuilder::new()
        .activities(vec![make_activity("act_a", None, Some("stripe"))])
        .try_build();
    let err = result.unwrap_err();
    assert!(matches!(
        err,
        HarvestBuilderError::ConcurrencyKeyWithoutCap { ref activity, ref key }
            if activity == "act_a" && key == "stripe"
    ));
    assert!(err.to_string().contains("act_a"));
    assert!(err.to_string().contains("stripe"));
}

#[test]
fn builder_rejects_implicit_key_cap_mismatch_with_explicit_key() {
    // act_a uses max_concurrent=5 with no key (implicit key = "act_a").
    // act_b explicitly declares key="act_a" with a different cap.
    // Both would resolve to the same effective key at runtime, so caps must agree.
    let result = HarvestBuilder::new()
        .activities(vec![
            make_activity("act_a", Some(5), None),
            make_activity("act_b", Some(10), Some("act_a")),
        ])
        .try_build();
    let err = result.unwrap_err();
    assert!(
        matches!(err, HarvestBuilderError::ConcurrencyKeyMismatch { ref key, .. } if key == "act_a"),
        "expected ConcurrencyKeyMismatch for key 'act_a', got: {err}"
    );
}

#[test]
fn builder_accepts_implicit_key_matching_explicit_key_same_cap() {
    // act_a: implicit key = "act_a", cap = 5
    // act_b: explicit key = "act_a", cap = 5 → same effective key and same cap → ok
    let result = HarvestBuilder::new()
        .activities(vec![
            make_activity("act_a", Some(5), None),
            make_activity("act_b", Some(5), Some("act_a")),
        ])
        .try_build();
    assert!(result.is_ok());
}

#[test]
fn builder_rejects_zero_concurrency_cap() {
    // max_concurrent = 0 makes the COUNT check always fail (0 running < 0 is
    // never true), permanently deferring every task for this activity.
    let result = HarvestBuilder::new()
        .activities(vec![make_activity("act_a", Some(0), Some("stripe"))])
        .try_build();
    let err = result.unwrap_err();
    assert!(matches!(
        err,
        HarvestBuilderError::ZeroConcurrencyCap { ref activity }
            if activity == "act_a"
    ));
    assert!(err.to_string().contains("act_a"));
}

#[test]
fn builder_rejects_zero_workflow_concurrency_limit() {
    use crate::concurrency::ConcurrencyPolicy;
    let result = HarvestBuilder::new()
        .workflows(vec![WorkflowInfo {
            mcp_hints: crate::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "report_wf",
            module: "test",
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            execution_timeout: None,
            chain_execution_timeout: None,
            sla: None,
            concurrency: Some(ConcurrencyPolicy::new("input.tenant_id", 0)),

            debounce: None,
            batch: None,
            throttle: None,
            max_input_bytes: None,
            owner: None,
            runbook_url: None,
            severity: None,
            description: None,
            input_schema: None,
            output_schema: None,
            error_schema: None,
            retry_policy: None,
        }])
        .try_build();
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::ZeroWorkflowConcurrencyLimit { ref workflow }
                if workflow == "report_wf"
        ),
        "expected ZeroWorkflowConcurrencyLimit, got: {err}"
    );
    assert!(err.to_string().contains("report_wf"));
}

/// Minimal `WorkflowInfo` carrying `throttle` and nothing else non-default,
/// for the `validate_workflow_throttle_policies` tests below.
fn throttled_wf_info(throttle: crate::throttle::ThrottlePolicy) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: crate::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: "report_wf",
        module: "test",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: Some(throttle),
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

#[test]
fn builder_rejects_directly_constructed_throttle_policy_with_burst_below_one() {
    use crate::throttle::ThrottlePolicy;
    let result = HarvestBuilder::new()
        .workflows(vec![throttled_wf_info(ThrottlePolicy {
            refill_per_sec: 1.0,
            burst: 0.5,
            key_expr: None,
            schedule_to_start: None,
        })])
        .try_build();
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::InvalidWorkflowThrottlePolicy { ref workflow, .. }
                if workflow == "report_wf"
        ),
        "expected InvalidWorkflowThrottlePolicy, got: {err}"
    );
    assert!(err.to_string().contains("burst"));
}

#[test]
fn builder_rejects_directly_constructed_throttle_policy_with_infinite_burst() {
    use crate::throttle::ThrottlePolicy;
    let result = HarvestBuilder::new()
        .workflows(vec![throttled_wf_info(ThrottlePolicy {
            refill_per_sec: 1.0,
            burst: f64::INFINITY,
            key_expr: None,
            schedule_to_start: None,
        })])
        .try_build();
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::InvalidWorkflowThrottlePolicy { ref workflow, .. }
                if workflow == "report_wf"
        ),
        "expected InvalidWorkflowThrottlePolicy, got: {err}"
    );
    assert!(err.to_string().contains("finite"));
}

#[test]
fn builder_rejects_directly_constructed_throttle_policy_with_nonpositive_refill() {
    use crate::throttle::ThrottlePolicy;
    let result = HarvestBuilder::new()
        .workflows(vec![throttled_wf_info(ThrottlePolicy {
            refill_per_sec: 0.0,
            burst: 5.0,
            key_expr: None,
            schedule_to_start: None,
        })])
        .try_build();
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::InvalidWorkflowThrottlePolicy { ref workflow, .. }
                if workflow == "report_wf"
        ),
        "expected InvalidWorkflowThrottlePolicy, got: {err}"
    );
    assert!(err.to_string().contains("refill_per_sec"));
}

#[test]
fn builder_accepts_a_valid_directly_constructed_throttle_policy() {
    use crate::throttle::ThrottlePolicy;
    let result = HarvestBuilder::new()
        .workflows(vec![throttled_wf_info(ThrottlePolicy {
            refill_per_sec: 1.667,
            burst: 20.0,
            key_expr: Some("input.tenant_id"),
            schedule_to_start: None,
        })])
        .try_build();
    assert!(result.is_ok(), "expected Ok, got: {:?}", result.err());
}

/// Minimal `WorkflowInfo` carrying only the three duration fields
/// `validate_workflow_duration_fields` (issue #1163) checks, for the
/// tests below.
fn wf_info_with_durations(
    execution_timeout: Option<Duration>,
    chain_execution_timeout: Option<Duration>,
    sla: Option<Duration>,
) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: crate::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: "report_wf",
        module: "test",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout,
        chain_execution_timeout,
        sla,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

/// The largest `std::time::Duration` that `chrono::Duration::from_std`
/// could convert. One nanosecond past this must be rejected.
fn chrono_duration_ceiling() -> Duration {
    MAX_WORKFLOW_DURATION
}

#[test]
fn validate_workflow_duration_fields_accepts_none_and_the_exact_ceiling() {
    let ceiling = chrono_duration_ceiling();
    let workflows = vec![wf_info_with_durations(
        Some(ceiling),
        Some(ceiling),
        Some(ceiling),
    )];
    assert!(
        validate_workflow_duration_fields(&workflows).is_ok(),
        "expected the exact workflow duration ceiling to be accepted"
    );
    assert!(validate_workflow_duration_fields(&[wf_info_with_durations(None, None, None)]).is_ok());
}

#[test]
fn validate_workflow_duration_fields_rejects_execution_timeout_past_the_ceiling() {
    let over = chrono_duration_ceiling() + Duration::from_nanos(1);
    let err = validate_workflow_duration_fields(&[wf_info_with_durations(Some(over), None, None)])
        .unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::UnrepresentableWorkflowDuration {
                ref workflow,
                field: "execution_timeout",
                actual,
                ..
            } if workflow == "report_wf" && actual == over
        ),
        "expected UnrepresentableWorkflowDuration naming execution_timeout, got: {err}"
    );
}

#[test]
fn validate_workflow_duration_fields_rejects_chain_execution_timeout_past_the_ceiling() {
    let over = chrono_duration_ceiling() + Duration::from_nanos(1);
    let err = validate_workflow_duration_fields(&[wf_info_with_durations(None, Some(over), None)])
        .unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::UnrepresentableWorkflowDuration {
                ref workflow,
                field: "chain_execution_timeout",
                ..
            } if workflow == "report_wf"
        ),
        "expected UnrepresentableWorkflowDuration naming chain_execution_timeout, got: {err}"
    );
}

/// A backend that never calls `try_build` refuses the same duration.
#[test]
fn validate_workflow_durations_refuses_what_try_build_refuses() {
    let over = chrono_duration_ceiling() + Duration::from_nanos(1);
    let builder =
        HarvestBuilder::new().workflows(vec![wf_info_with_durations(None, Some(over), None)]);
    let err = builder.validate_workflow_durations().unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::UnrepresentableWorkflowDuration {
                field: "chain_execution_timeout",
                ..
            }
        ),
        "got: {err}"
    );
    assert!(
        HarvestBuilder::new()
            .workflows(vec![wf_info_with_durations(None, None, None)])
            .validate_workflow_durations()
            .is_ok()
    );
}

/// The two run ceilings read back before the build.
#[test]
fn the_run_ceilings_read_back_before_the_build() {
    let builder = HarvestBuilder::new();
    assert_eq!(builder.max_workflow_execution_timeout_config(), None);
    assert_eq!(builder.max_workflow_chain_timeout_config(), None);
    let builder = builder
        .max_workflow_execution_timeout(Duration::from_secs(60))
        .max_workflow_chain_timeout(Duration::from_secs(3600));
    assert_eq!(
        builder.max_workflow_execution_timeout_config(),
        Some(Duration::from_secs(60))
    );
    assert_eq!(
        builder.max_workflow_chain_timeout_config(),
        Some(Duration::from_secs(3600))
    );
}

#[test]
fn validate_workflow_duration_fields_rejects_sla_past_the_ceiling() {
    let over = chrono_duration_ceiling() + Duration::from_nanos(1);
    let err = validate_workflow_duration_fields(&[wf_info_with_durations(None, None, Some(over))])
        .unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::UnrepresentableWorkflowDuration {
                ref workflow,
                field: "sla",
                ..
            } if workflow == "report_wf"
        ),
        "expected UnrepresentableWorkflowDuration naming sla, got: {err}"
    );
}

/// The `999999999999d` repro from the issue: expressible through
/// `task_duration`'s checked `u64` arithmetic (well under `u64::MAX`
/// seconds) but far past [`MAX_WORKFLOW_DURATION`].
#[test]
fn validate_workflow_duration_fields_rejects_the_issue_repro_value() {
    let almost_2_7_billion_years = Duration::from_hours(23_999_999_999_976);
    let err = validate_workflow_duration_fields(&[wf_info_with_durations(
        Some(almost_2_7_billion_years),
        None,
        None,
    )])
    .unwrap_err();
    assert!(matches!(
        err,
        HarvestBuilderError::UnrepresentableWorkflowDuration { .. }
    ));
}

#[test]
fn harvest_builder_rejects_workflow_with_unrepresentable_execution_timeout() {
    let over = chrono_duration_ceiling() + Duration::from_secs(1);
    let result = HarvestBuilder::new()
        .workflows(vec![wf_info_with_durations(Some(over), None, None)])
        .try_build();
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::UnrepresentableWorkflowDuration {
                ref workflow,
                field: "execution_timeout",
                ..
            } if workflow == "report_wf"
        ),
        "expected UnrepresentableWorkflowDuration, got: {err}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains("report_wf"),
        "message should name the workflow: {msg}"
    );
    assert!(
        msg.contains("execution_timeout"),
        "message should name the field: {msg}"
    );
    assert!(
        msg.contains("ceiling"),
        "message should name the representable ceiling: {msg}"
    );
}

/// The #743 DAG shadow `WorkflowInfo` gets the same validation as a
/// `#[workflow]`-declared one. `HarvestBuilder::dags` pushes it from
/// `DagInfo::as_workflow_info` into `self.workflows` before `try_build`.
/// Otherwise a DAG's `#[dag(execution_timeout = "...")]` could silently
/// vanish, the same bug this issue fixes for plain workflows.
#[cfg(feature = "unified-dag-execution")]
#[test]
fn harvest_builder_rejects_dag_with_unrepresentable_execution_timeout() {
    let over = chrono_duration_ceiling() + Duration::from_secs(1);
    let mut dag = fake_unified_dag_info();
    dag.execution_timeout = Some(over);
    let result = HarvestBuilder::new().dags(vec![dag]).try_build();
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::UnrepresentableWorkflowDuration {
                ref workflow,
                field: "execution_timeout",
                ..
            } if workflow == "daily_etl"
        ),
        "expected UnrepresentableWorkflowDuration for the DAG's shadow WorkflowInfo, got: {err}"
    );
}

#[test]
fn builder_accepts_workflow_with_nonzero_concurrency_limit() {
    use crate::concurrency::ConcurrencyPolicy;
    let result = HarvestBuilder::new()
        .workflows(vec![WorkflowInfo {
            mcp_hints: crate::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "report_wf",
            module: "test",
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            execution_timeout: None,
            chain_execution_timeout: None,
            sla: None,
            concurrency: Some(ConcurrencyPolicy::new("input.tenant_id", 5)),

            debounce: None,
            batch: None,
            throttle: None,
            max_input_bytes: None,
            owner: None,
            runbook_url: None,
            severity: None,
            description: None,
            input_schema: None,
            output_schema: None,
            error_schema: None,
            retry_policy: None,
        }])
        .try_build();
    assert!(result.is_ok());
}

// ── Builder-level activity default floor (issue #620) ─────────────────
//
// `default_activity_retry_policy` and `default_activity_start_to_close`
// both default to `None`. So an unset config keeps the behaviour from
// before #620 byte for byte (opt-in, AC1/AC6).

#[test]
fn worker_config_activity_defaults_default_to_none() {
    use crate::policy::RetryPolicy;

    let config = WorkerConfig::default();
    assert!(
        config.default_activity_retry_policy.is_none(),
        "default activity retry policy must be unset by default (opt-in)"
    );
    // Issue #1808 replaces the opt-in start_to_close floor with a shipped
    // default. The retry floor stays opt-in.
    assert_eq!(
        config.default_activity_start_to_close,
        Some(DEFAULT_ACTIVITY_START_TO_CLOSE),
    );

    // The two builder methods set the floors and are chainable.
    let configured = WorkerConfig::default()
        .with_default_activity_retry_policy(RetryPolicy::fixed(4, Duration::from_millis(50)))
        .with_default_activity_start_to_close(Duration::from_secs(300));
    assert_eq!(
        configured
            .default_activity_retry_policy
            .as_ref()
            .map(|p| p.max_attempts),
        Some(4),
    );
    assert_eq!(
        configured.default_activity_start_to_close,
        Some(Duration::from_secs(300)),
    );
}

// ── Shutdown timeout default (issue #1813) ────────────────────────────

/// The default drain ends before the Kubernetes default grace period. The
/// headroom lets the worker mark itself stopped before a `SIGKILL`.
#[test]
fn default_shutdown_timeout_ends_before_the_kubernetes_grace_period() {
    let kubernetes_grace_period = Duration::from_secs(30);
    let headroom = Duration::from_secs(5);
    assert_eq!(
        WorkerConfig::default().shutdown_timeout,
        DEFAULT_SHUTDOWN_TIMEOUT
    );
    assert!(
        WorkerConfig::default().shutdown_timeout + headroom <= kubernetes_grace_period,
        "shutdown_timeout {:?} leaves less than {headroom:?} before SIGKILL",
        WorkerConfig::default().shutdown_timeout,
    );
}

// ── Shipped activity start-to-close default (issue #1808) ─────────────

#[test]
fn worker_config_default_activity_start_to_close_is_ten_minutes() {
    assert_eq!(DEFAULT_ACTIVITY_START_TO_CLOSE, Duration::from_secs(600));
    assert_eq!(
        WorkerConfig::default().default_activity_start_to_close,
        Some(DEFAULT_ACTIVITY_START_TO_CLOSE),
    );
}

#[test]
fn without_default_activity_start_to_close_clears_the_default() {
    let config = WorkerConfig::default().without_default_activity_start_to_close();
    assert_eq!(config.default_activity_start_to_close, None);
}

/// One regular activity type per bound, two with no bound, and one local type.
fn timeout_matrix() -> Vec<ActivityInfo> {
    let mut stc = make_activity("has_stc", None, None);
    stc.default_start_to_close = Some(Duration::from_secs(30));
    let mut s2c = make_activity("has_s2c", None, None);
    s2c.default_schedule_to_close = Some(Duration::from_secs(30));
    let mut hb = make_activity("has_heartbeat", None, None);
    hb.default_heartbeat_timeout = Some(Duration::from_secs(30));
    vec![
        make_activity("bare_one", None, None),
        stc,
        s2c,
        hb,
        make_local_activity("bare_local", None),
        make_activity("bare_two", None, None),
    ]
}

#[test]
fn activities_without_timeout_names_only_unbounded_regular_types() {
    // The local cap always bounds a local activity.
    assert_eq!(
        activities_without_timeout(&timeout_matrix()),
        vec!["bare_one", "bare_two"],
    );
}

#[test]
fn activities_without_timeout_uses_the_last_registration_of_a_name() {
    let mut bounded = make_activity("twice", None, None);
    bounded.default_start_to_close = Some(Duration::from_secs(30));
    // The registry keeps the last registration, so the name is bounded.
    let first_bare = vec![make_activity("twice", None, None), bounded];
    assert_eq!(activities_without_timeout(&first_bare), Vec::<&str>::new());
    // A name registered twice with no bound is listed once.
    let both_bare = vec![
        make_activity("twice", None, None),
        make_activity("twice", None, None),
    ];
    assert_eq!(activities_without_timeout(&both_bare), vec!["twice"]);
}

/// A writer that keeps every formatted log line in memory.
#[derive(Clone, Default)]
struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuf {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Run `f` and return the WARN lines that it logs.
fn capture_warnings(f: impl FnOnce()) -> String {
    let buf = LogBuf::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(buf.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    let bytes = buf.0.lock().unwrap().clone();
    String::from_utf8(bytes).unwrap()
}

/// The log line that names the activity types with no bound.
fn timeout_warning(logs: &str) -> Option<&str> {
    logs.lines().find(|l| l.contains("issue #1808"))
}

#[test]
fn startup_warning_lists_offending_activity_types() {
    let logs = capture_warnings(|| {
        HarvestBuilder::new()
            .activities(timeout_matrix())
            .try_build()
            .expect("a missing timeout never blocks the build");
    });
    let line = timeout_warning(&logs).expect("try_build logs the warning");
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains("bare_one, bare_two"), "{line}");
    for bounded in ["has_stc", "has_s2c", "has_heartbeat", "bare_local"] {
        assert!(!line.contains(bounded), "{bounded} is bounded: {line}");
    }
    // The line names the default that bounds these types.
    assert!(
        line.contains("default_activity_start_to_close=600s"),
        "{line}"
    );
}

#[test]
fn startup_warning_says_unbounded_when_the_default_is_off() {
    let logs = capture_warnings(|| {
        HarvestBuilder::new()
            .activities(timeout_matrix())
            .worker(WorkerConfig::default().without_default_activity_start_to_close())
            .try_build()
            .expect("a missing timeout never blocks the build");
    });
    let line = timeout_warning(&logs).expect("try_build logs the warning");
    assert!(line.contains("bare_one, bare_two"), "{line}");
    assert!(line.contains("can run forever"), "{line}");
}

#[test]
fn startup_warning_is_silent_when_every_activity_type_is_bounded() {
    let mut matrix = timeout_matrix();
    matrix.retain(|a| !a.name.starts_with("bare_") || a.is_local);
    let logs = capture_warnings(|| {
        HarvestBuilder::new()
            .activities(matrix)
            .try_build()
            .expect("build");
    });
    assert_eq!(timeout_warning(&logs), None, "{logs}");
}

// ── Retry-After ceiling (issue #744) ───────────────────────────────────

#[test]
fn worker_config_retry_after_ceiling_has_sane_default_and_is_configurable() {
    let config = WorkerConfig::default();
    assert_eq!(
        config.retry_after_ceiling,
        crate::builder::DEFAULT_RETRY_AFTER_CEILING,
        "the ceiling must always be present with a sane default (AC3)"
    );

    let configured = WorkerConfig::default().with_retry_after_ceiling(Duration::from_secs(90));
    assert_eq!(configured.retry_after_ceiling, Duration::from_secs(90));
}

// ── Local activity cap tests ──────────────────────────────────────────

#[test]
fn worker_config_max_local_activity_start_to_close_defaults_to_60s() {
    let config = WorkerConfig::default();
    assert_eq!(
        config.max_local_activity_start_to_close,
        Duration::from_secs(60)
    );
}

// ── Workflow-task timeout tests (issue #494) ──────────────────────────

#[test]
fn worker_config_workflow_task_timeout_defaults_to_10s() {
    assert_eq!(
        WorkerConfig::default().workflow_task_timeout,
        Duration::from_secs(10)
    );
}

#[test]
fn worker_config_with_workflow_task_timeout_overrides() {
    let config = WorkerConfig::default().with_workflow_task_timeout(Duration::from_secs(30));
    assert_eq!(config.workflow_task_timeout, Duration::from_secs(30));
}

#[test]
fn worker_config_workflow_task_timeout_zero_disables() {
    let config = WorkerConfig::default().with_workflow_task_timeout(Duration::ZERO);
    assert_eq!(config.workflow_task_timeout, Duration::ZERO);
}

#[test]
fn worker_config_poison_pill_threshold_defaults_to_3() {
    assert_eq!(WorkerConfig::default().poison_pill_threshold, 3);
}

#[test]
fn worker_config_with_poison_pill_threshold_overrides() {
    let config = WorkerConfig::default().with_poison_pill_threshold(7);
    assert_eq!(config.poison_pill_threshold, 7);
}

#[test]
fn worker_config_poison_pill_threshold_zero_disables() {
    let config = WorkerConfig::default().with_poison_pill_threshold(0);
    assert_eq!(config.poison_pill_threshold, 0);
}

// ── Capability-miss redelivery budget tests (issue #804) ──────────────

#[test]
fn worker_config_capability_miss_max_redeliveries_defaults_to_5() {
    // AC3 asks for a "configurable number ... (default small, e.g. 5)".
    assert_eq!(
        WorkerConfig::default().capability_miss_max_redeliveries,
        5,
        "the default redelivery budget must be small but large enough to \
         outlast a rolling pod flip"
    );
}

#[test]
fn worker_config_with_capability_miss_max_redeliveries_overrides() {
    let config = WorkerConfig::default().with_capability_miss_max_redeliveries(12);
    assert_eq!(config.capability_miss_max_redeliveries, 12);
}

#[cfg(feature = "db")]
#[test]
fn worker_config_capability_miss_zero_escalates_immediately() {
    // `0` is NOT an off-switch for the feature: it means "escalate on the
    // first miss", i.e. the pre-#804 fail-fast behaviour. This pins it
    // against a reading of 0 as "release forever". That reading would let
    // a genuinely unregistered type bounce indefinitely, the exact hazard
    // the budget bounds.
    let config = WorkerConfig::default().with_capability_miss_max_redeliveries(0);
    assert_eq!(config.capability_miss_max_redeliveries, 0);
    assert_eq!(
        crate::worker::capability_miss_decision(
            1,
            1,
            config.capability_miss_max_redeliveries,
            crate::worker::FleetCapabilityEvidence::AllLiveWorkersMissed,
        ),
        crate::worker::CapabilityMissAction::Escalate
    );
}

#[cfg(feature = "db")]
#[test]
fn worker_config_capability_miss_budget_is_threaded_into_the_runtime_config() {
    // The knob is inert unless it reaches WorkerRuntimeConfig — the struct
    // the worker's dispatch path actually reads. This is the same threading
    // contract `poison_pill_threshold` has.
    let config = WorkerConfig::default().with_capability_miss_max_redeliveries(9);
    let runtime: crate::worker::WorkerRuntimeConfig = config.into();
    assert_eq!(runtime.capability_miss_max_redeliveries, 9);
}

// ── Workflow panic-retry budget tests (issue #782) ────────────────────

#[test]
fn worker_config_workflow_panic_max_attempts_defaults_to_3() {
    assert_eq!(WorkerConfig::default().workflow_panic_max_attempts, 3);
}

#[test]
fn worker_config_with_workflow_panic_max_attempts_overrides() {
    let config = WorkerConfig::default().with_workflow_panic_max_attempts(5);
    assert_eq!(config.workflow_panic_max_attempts, 5);
}

#[test]
fn worker_config_workflow_panic_max_attempts_zero_is_terminal_on_first_panic() {
    let config = WorkerConfig::default().with_workflow_panic_max_attempts(0);
    assert_eq!(config.workflow_panic_max_attempts, 0);
}

// `WorkerRuntimeConfig` lives in the `db`-gated `worker` module, so this
// threading assertion is only compiled under the `db` feature.
#[cfg(feature = "db")]
#[test]
fn worker_runtime_config_threads_workflow_panic_max_attempts() {
    use crate::worker::WorkerRuntimeConfig;
    let cfg = WorkerConfig::default().with_workflow_panic_max_attempts(7);
    let runtime: WorkerRuntimeConfig = cfg.into();
    assert_eq!(runtime.workflow_panic_max_attempts, 7);
}

#[test]
fn builder_accepts_local_activity_within_cap() {
    let result = HarvestBuilder::new()
        .activities(vec![make_local_activity(
            "compute_hash",
            Some(Duration::from_secs(30)),
        )])
        .try_build();
    assert!(result.is_ok());
}

#[test]
fn builder_accepts_local_activity_with_no_start_to_close() {
    let result = HarvestBuilder::new()
        .activities(vec![make_local_activity("compute_hash", None)])
        .try_build();
    assert!(result.is_ok());
}

#[test]
fn builder_rejects_local_activity_exceeding_cap() {
    let result = HarvestBuilder::new()
        .activities(vec![make_local_activity(
            "slow_local",
            Some(Duration::from_secs(120)),
        )])
        .try_build();
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            HarvestBuilderError::LocalActivityStartToCloseExceedsCap {
                ref activity, ..
            } if activity == "slow_local"
        ),
        "expected LocalActivityStartToCloseExceedsCap, got {err}"
    );
    assert!(err.to_string().contains("slow_local"));
}

#[test]
fn builder_rejects_local_activity_exactly_at_cap_boundary_when_exceeded() {
    // Exactly 60s is fine; 61s should fail.
    let at_cap = HarvestBuilder::new()
        .activities(vec![make_local_activity(
            "edge_case",
            Some(Duration::from_secs(60)),
        )])
        .try_build();
    assert!(at_cap.is_ok());

    let over_cap = HarvestBuilder::new()
        .activities(vec![make_local_activity(
            "edge_case",
            Some(Duration::from_secs(61)),
        )])
        .try_build();
    assert!(over_cap.is_err());
}

#[test]
fn builder_accepts_custom_cap_that_fits_activity() {
    let worker = WorkerConfig {
        max_local_activity_start_to_close: Duration::from_secs(120),
        ..WorkerConfig::default()
    };
    let result = HarvestBuilder::new()
        .activities(vec![make_local_activity(
            "slow_local",
            Some(Duration::from_secs(90)),
        )])
        .worker(worker)
        .try_build();
    assert!(result.is_ok());
}

#[test]
fn regular_activity_is_not_subject_to_local_cap() {
    // A regular activity with start_to_close > 60s should not be rejected
    // by the local activity cap validator.
    let result = HarvestBuilder::new()
        .activities(vec![ActivityInfo {
            name: "long_running",
            module: "test",
            default_retry_policy: None,
            default_start_to_close: Some(Duration::from_secs(300)),
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            is_local: false,
            max_input_bytes: None,
            max_result_bytes: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            requires: None,
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            input_schema: None,
            output_schema: None,
        }])
        .try_build();
    assert!(result.is_ok());
}

// ── max_workflow_execution_timeout tests (issue #243) ─────────────────────

#[test]
fn builder_max_workflow_execution_timeout_defaults_to_none() {
    let built = HarvestBuilder::new().build();
    assert!(
        built.max_workflow_execution_timeout.is_none(),
        "default ceiling must be None"
    );
}

#[test]
fn builder_max_workflow_execution_timeout_is_carried_through_build() {
    let ceiling = Duration::from_hours(24);
    let built = HarvestBuilder::new()
        .max_workflow_execution_timeout(ceiling)
        .build();
    assert_eq!(
        built.max_workflow_execution_timeout,
        Some(ceiling),
        "ceiling must survive build()"
    );
}

#[test]
fn builder_max_workflow_execution_timeout_accessor_matches_field() {
    let ceiling = Duration::from_secs(3_600);
    let built = HarvestBuilder::new()
        .max_workflow_execution_timeout(ceiling)
        .build();
    assert_eq!(
        built.max_workflow_execution_timeout_ceiling(),
        Some(ceiling)
    );
}

// ── usage_window_ceiling tests (issue #596) ────────────────────────────────

#[test]
fn builder_usage_window_ceiling_defaults_to_ninety_days() {
    let built = HarvestBuilder::new().build();
    assert_eq!(
        built.usage_window_ceiling,
        crate::usage::default_usage_window_ceiling()
    );
}

#[test]
fn builder_usage_window_ceiling_is_carried_through_build() {
    let ceiling = Duration::from_secs(3600);
    let built = HarvestBuilder::new().usage_window_ceiling(ceiling).build();
    assert_eq!(
        built.usage_window_ceiling, ceiling,
        "ceiling must survive build()"
    );
}

#[test]
fn builder_usage_max_groups_defaults_to_ten_thousand() {
    let built = HarvestBuilder::new().build();
    assert_eq!(
        built.usage_max_groups,
        crate::usage::default_usage_max_groups()
    );
}

#[test]
fn builder_usage_max_groups_is_carried_through_build() {
    let built = HarvestBuilder::new().usage_max_groups(42).build();
    assert_eq!(built.usage_max_groups, 42, "cap must survive build()");
}

// ── CronInTimezone builder validation ────────────────────────────────────

#[test]
fn builder_rejects_unknown_timezone_in_workflow_schedule() {
    let result = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .workflow_schedule(WorkflowSchedule::new(
            "test",
            Schedule::CronInTimezone {
                expr: "0 9 * * *".to_string(),
                tz: "Not/ATimezone".to_string(),
            },
        ))
        .try_build();

    let err = result.unwrap_err();
    assert!(
        matches!(&err, HarvestBuilderError::UnknownTimezone { name } if name == "Not/ATimezone"),
        "expected UnknownTimezone, got: {err:?}"
    );
}

#[test]
fn builder_accepts_valid_timezone_in_workflow_schedule() {
    let result = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .workflow_schedule(WorkflowSchedule::new(
            "test",
            Schedule::CronInTimezone {
                expr: "0 9 * * 1-5".to_string(),
                tz: "America/Los_Angeles".to_string(),
            },
        ))
        .try_build();

    assert!(
        result.is_ok(),
        "valid timezone must be accepted: {result:?}"
    );
}

fn named_workflow_info(name: &'static str) -> WorkflowInfo {
    WorkflowInfo {
        name,
        ..fake_workflow_info()
    }
}

#[test]
fn builder_rejects_all_writable_shards_on_plain_workflow_schedule() {
    // A plain (non-DAG, non-canary) workflow that opts into
    // `all_writable_shards` is rejected at build time. The fire path would
    // mint its executions on the default shard (issue #796).
    let result = HarvestBuilder::new()
        .workflows(vec![named_workflow_info("nightly")])
        .workflow_schedule(
            WorkflowSchedule::new("nightly", Schedule::Interval(Duration::from_secs(60)))
                .with_all_writable_shards(),
        )
        .try_build();

    let err = result.unwrap_err();
    assert!(
        matches!(
            &err,
            HarvestBuilderError::AllWritableShardsUnsupported { workflow_name }
                if workflow_name == "nightly"
        ),
        "expected AllWritableShardsUnsupported, got: {err:?}"
    );
}

#[test]
fn builder_accepts_all_writable_shards_on_canary_schedule() {
    // The built-in liveness canary (name starts with the reserved prefix)
    // is allowed to opt in.
    let result = HarvestBuilder::new()
        .workflows(vec![named_workflow_info("__harvest_canary_probe__default")])
        .workflow_schedule(
            WorkflowSchedule::new(
                "__harvest_canary_probe__default",
                Schedule::Interval(Duration::from_secs(30)),
            )
            .with_all_writable_shards(),
        )
        .try_build();

    assert!(
        result.is_ok(),
        "canary schedule with all_writable_shards must be accepted: {result:?}"
    );
}

#[test]
fn builder_accepts_all_writable_shards_on_dag_schedule() {
    // A DAG schedule (dag_name Some) encodes its shard on the fire path, so
    // the flag is supported.
    let mut sched = WorkflowSchedule::new("daily_etl", Schedule::Interval(Duration::from_secs(60)))
        .with_all_writable_shards();
    sched.dag_name = Some("daily_etl".to_string());

    let result = HarvestBuilder::new()
        .workflows(vec![named_workflow_info("daily_etl")])
        .workflow_schedule(sched)
        .try_build();

    assert!(
        result.is_ok(),
        "DAG schedule with all_writable_shards must be accepted: {result:?}"
    );
}

#[test]
fn builder_accepts_plain_workflow_schedule_without_the_flag() {
    // Default behaviour is unchanged: a plain schedule without the flag
    // builds fine.
    let result = HarvestBuilder::new()
        .workflows(vec![named_workflow_info("nightly")])
        .workflow_schedule(WorkflowSchedule::new(
            "nightly",
            Schedule::Interval(Duration::from_secs(60)),
        ))
        .try_build();

    assert!(
        result.is_ok(),
        "plain schedule without the flag must be accepted: {result:?}"
    );
}

#[test]
fn builder_rejects_unknown_timezone_in_dag_schedule() {
    fn build(_dag: &mut DagBuilder) {}
    let dag = DagInfo {
        name: "daily_etl",
        module: "test",
        schedule: Some(Schedule::CronInTimezone {
            expr: "0 9 * * 1-5".to_string(),
            tz: "Not/ATimezone".to_string(),
        }),
        catchup: false,
        max_active_runs: 1,
        default_queue: None,
        builder: build,
        workflow_handler: None,
        jitter: std::time::Duration::ZERO,
        overlap_policy: crate::policy::OverlapPolicy::Skip,
        buffer_all_max: 100,
        owner: None,
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    };
    let result = HarvestBuilder::new().dags(vec![dag]).try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::UnknownTimezone { ref name }) if name == "Not/ATimezone"
        ),
        "unknown timezone in DAG schedule must be rejected at build time: {result:?}"
    );
}

#[test]
fn builder_accepts_valid_timezone_in_dag_schedule() {
    fn build(_dag: &mut DagBuilder) {}
    let dag = DagInfo {
        name: "daily_etl",
        module: "test",
        schedule: Some(Schedule::CronInTimezone {
            expr: "0 9 * * 1-5".to_string(),
            tz: "America/New_York".to_string(),
        }),
        catchup: false,
        max_active_runs: 1,
        default_queue: None,
        builder: build,
        workflow_handler: None,
        jitter: std::time::Duration::ZERO,
        overlap_policy: crate::policy::OverlapPolicy::Skip,
        buffer_all_max: 100,
        owner: None,
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    };
    let result = HarvestBuilder::new().dags(vec![dag]).try_build();
    assert!(
        result.is_ok(),
        "valid timezone in DAG schedule must be accepted: {result:?}"
    );
}

#[test]
fn builder_rejects_disagreeing_rate_limits_on_same_key() {
    let act1 = ActivityInfo {
        name: "act1",
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: Some(10.0),
        rate_limit_burst: Some(5.0),
        rate_limit_key: Some("stripe"),
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };
    let act2 = ActivityInfo {
        name: "act2",
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: Some(20.0), // mismatched rps!
        rate_limit_burst: Some(5.0),
        rate_limit_key: Some("stripe"),
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };

    let result = HarvestBuilder::new()
        .activities(vec![act1, act2])
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::RateLimitKeyMismatch { ref key, .. }) if key == "stripe"
        ),
        "expected RateLimitKeyMismatch error, got: {result:?}"
    );
}

#[test]
fn builder_rejects_rate_limit_key_without_cap() {
    let act = ActivityInfo {
        name: "act1",
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: None, // Missing RPS!
        rate_limit_burst: None,
        rate_limit_key: Some("stripe"),
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };

    let result = HarvestBuilder::new().activities(vec![act]).try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::RateLimitKeyWithoutCap { ref activity, ref key })
                if activity == "act1" && key == "stripe"
        ),
        "expected RateLimitKeyWithoutCap error, got: {result:?}"
    );
}

/// An activity with a rate limit and the given rate and burst.
fn rated_activity(rps: f64, burst: Option<f64>) -> ActivityInfo {
    ActivityInfo {
        name: "slow",
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: Some(rps),
        rate_limit_burst: burst,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    }
}

/// A claim debits one whole token. A bucket that holds less never admits a
/// task, so the builder refuses it. The burst defaults to the rate.
#[test]
fn builder_rejects_a_burst_below_one_token() {
    for (rps, burst) in [(0.5, None), (5.0, Some(0.5))] {
        let result = HarvestBuilder::new()
            .activities(vec![rated_activity(rps, burst)])
            .try_build();
        assert!(
            matches!(
                result,
                Err(HarvestBuilderError::RateLimitBurstBelowOne { ref activity })
                    if activity == "slow"
            ),
            "rps {rps}, burst {burst:?}: expected RateLimitBurstBelowOne, got: {result:?}"
        );
    }
    let slow_but_whole = HarvestBuilder::new()
        .activities(vec![rated_activity(0.5, Some(1.0))])
        .try_build();
    assert!(
        slow_but_whole.is_ok(),
        "a sub-unit rate with a whole burst builds: {slow_but_whole:?}"
    );
}

#[test]
fn builder_rejects_static_rate_limit_key_with_reserved_dyn_rate_prefix() {
    // A static `rate_limit_key` must not squat the `dyn-rate:` namespace
    // reserved for per-key/dynamic buckets (issue #699). It could collide
    // first-writer-wins with a generated dynamic bucket.
    let act = ActivityInfo {
        name: "act1",
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: Some(50.0),
        rate_limit_burst: None,
        rate_limit_key: Some("dyn-rate:9:tenant_id:acme"),
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };
    let result = HarvestBuilder::new().activities(vec![act]).try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::RateLimitKeyReservedPrefix {
                ref activity,
                ref key,
                prefix,
            }) if activity == "act1"
                && key == "dyn-rate:9:tenant_id:acme"
                && prefix == "dyn-rate:"
        ),
        "expected RateLimitKeyReservedPrefix, got: {result:?}"
    );
}

/// The reserved-prefix check runs on the EFFECTIVE static key, which falls
/// back to the activity NAME when no `rate_limit_key` is given (issue
/// #1127). Otherwise a hand-built `ActivityInfo` named like a generated
/// bucket registers a squatting static bucket. The idle-bucket GC then
/// collects it and strands its tasks until a worker restart.
#[test]
fn build_rejects_an_activity_whose_name_squats_a_reserved_prefix() {
    let act = ActivityInfo {
        name: "start-throttle:reports",
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: Some(5.0),
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };
    let result = HarvestBuilder::new().activities(vec![act]).try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::RateLimitKeyReservedPrefix {
                ref activity,
                ref key,
                prefix,
            }) if activity == "start-throttle:reports"
                && key == "start-throttle:reports"
                && prefix == "start-throttle:"
        ),
        "expected RateLimitKeyReservedPrefix, got: {result:?}"
    );
}

/// ...but an activity merely NAMED like one, declaring no rate limit at
/// all, registers no bucket and must build fine.
#[test]
fn build_accepts_a_reserved_looking_name_that_declares_no_rate_limit() {
    let act = ActivityInfo {
        name: "dyn-rate:not-a-bucket",
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };
    assert!(
        HarvestBuilder::new()
            .activities(vec![act])
            .try_build()
            .is_ok(),
        "an activity that registers no bucket squats nothing"
    );
}

/// A static `rate_limit_key` in the `start-throttle:` namespace (issue
/// #607) is rejected for the same reason as `dyn-rate:`. Since issue #1127
/// the reason is stronger than namespace hygiene. The idle-bucket GC
/// collects that namespace. It relies on everything in it to re-register
/// with the work that needs it. A static key does not. So a collected one
/// strands every task enqueued before the next worker startup behind the
/// fail-closed claim gate.
#[test]
fn build_rejects_static_rate_limit_key_squatting_the_start_throttle_prefix() {
    let act = ActivityInfo {
        name: "act1",
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: Some(50.0),
        rate_limit_burst: None,
        rate_limit_key: Some("start-throttle:onboarding:acme"),
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };
    let result = HarvestBuilder::new().activities(vec![act]).try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::RateLimitKeyReservedPrefix {
                ref activity,
                ref key,
                prefix,
            }) if activity == "act1"
                && key == "start-throttle:onboarding:acme"
                && prefix == "start-throttle:"
        ),
        "expected RateLimitKeyReservedPrefix, got: {result:?}"
    );
}

// ── Dynamic per-key rate limits (issue #699) ──────────────────────────────

/// Build a bare `ActivityInfo` for the dynamic-per-key rate-limit tests.
fn rate_activity(
    name: &'static str,
    rps: Option<f64>,
    burst: Option<f64>,
    key: Option<&'static str>,
    key_expr: Option<&'static str>,
) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: rps,
        rate_limit_burst: burst,
        rate_limit_key: key,
        rate_limit_key_expr: key_expr,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    }
}

#[test]
fn builder_rejects_dynamic_rate_limit_key_without_rps() {
    let act = rate_activity("charge", None, None, None, Some("input.tenant_id"));
    let result = HarvestBuilder::new().activities(vec![act]).try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::RateLimitKeyExprWithoutCap { ref activity, ref key })
                if activity == "charge" && key == "input.tenant_id"
        ),
        "expected RateLimitKeyExprWithoutCap for dynamic key, got: {result:?}"
    );
    // The dynamic-form message names `rate_limit(...)` and `rps`, not the
    // static `rate_limit_key` wording (issue #699).
    let msg = result.unwrap_err().to_string();
    assert!(
        msg.contains("rate_limit(key"),
        "message should name rate_limit(key = ...): {msg}"
    );
    assert!(msg.contains("rps"), "message should mention rps: {msg}");
    assert!(
        !msg.contains("rate_limit_key ="),
        "dynamic message must not use the static rate_limit_key wording: {msg}"
    );
}

#[test]
fn builder_rejects_same_dynamic_key_expr_with_different_rps() {
    let a = rate_activity("charge", Some(10.0), None, None, Some("input.tenant_id"));
    let b = rate_activity("refund", Some(20.0), None, None, Some("input.tenant_id"));
    let result = HarvestBuilder::new().activities(vec![a, b]).try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::RateLimitKeyMismatch { ref key, .. })
                if key == "input.tenant_id"
        ),
        "expected RateLimitKeyMismatch for dynamic key_expr, got: {result:?}"
    );
}

#[test]
fn builder_normalizes_input_prefix_so_both_spellings_share_validation() {
    // `key = "input.tenant_id"` and `key = "tenant_id"` resolve the same
    // field and share one bucket (issue #699). So the mismatch guard must
    // catch a mismatched rps across the two spellings.
    let a = rate_activity("charge", Some(10.0), None, None, Some("input.tenant_id"));
    let b = rate_activity("refund", Some(20.0), None, None, Some("tenant_id"));
    let result = HarvestBuilder::new().activities(vec![a, b]).try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::RateLimitKeyMismatch { .. })
        ),
        "the two `input.` spellings must be validated together, got: {result:?}"
    );

    // Same field, same rps across both spellings → OK, and they produce the
    // SAME normalized bucket key.
    let c = rate_activity("a", Some(10.0), None, None, Some("input.tenant_id"));
    let d = rate_activity("b", Some(10.0), None, None, Some("tenant_id"));
    assert!(
        HarvestBuilder::new()
            .activities(vec![c, d])
            .try_build()
            .is_ok(),
        "matching rps across both spellings must build"
    );
    // The bucket-key equality is proven directly against the (db-gated) queue
    // helper. The builder-validation half above runs on every feature set.
    #[cfg(feature = "db")]
    assert_eq!(
        crate::queue::dynamic_rate_bucket_key("input.tenant_id", Some("acme")),
        crate::queue::dynamic_rate_bucket_key("tenant_id", Some("acme")),
        "both spellings must share one bucket key"
    );
}

#[test]
fn builder_accepts_matching_dynamic_key_expr_and_distinct_exprs() {
    // Same expr + same rps → OK; distinct exprs → OK; a static key alongside
    // is independent and does not collide.
    let a = rate_activity(
        "charge",
        Some(10.0),
        Some(20.0),
        None,
        Some("input.tenant_id"),
    );
    let b = rate_activity(
        "refund",
        Some(10.0),
        Some(20.0),
        None,
        Some("input.tenant_id"),
    );
    let c = rate_activity("notify", Some(5.0), None, None, Some("input.org"));
    let d = rate_activity("email", Some(3.0), None, Some("input.tenant_id"), None);
    let result = HarvestBuilder::new()
        .activities(vec![a, b, c, d])
        .try_build();
    assert!(
        result.is_ok(),
        "expected matching/distinct dynamic rate limits to build, got: {:?}",
        result.err()
    );
}

#[test]
fn builder_static_and_dynamic_key_maps_are_independent() {
    // A static key "tenant" and a dynamic key_expr "tenant" (same string)
    // must NOT be conflated. They live in separate validation maps and
    // namespaced buckets, so a mismatched rps across the two is no error.
    let stat = rate_activity("s", Some(10.0), None, Some("tenant"), None);
    let dyn_ = rate_activity("d", Some(99.0), None, None, Some("tenant"));
    let result = HarvestBuilder::new()
        .activities(vec![stat, dyn_])
        .try_build();
    assert!(
        result.is_ok(),
        "static and dynamic keys sharing a string must be independent, got: {:?}",
        result.err()
    );
}

// ── BatchStartConfig (issue #357) ─────────────────────────────────────────

#[test]
fn built_harvest_batch_start_config_defaults_to_spec_values() {
    use crate::batch_start::{DEFAULT_BATCH_START_MAX_BYTES, DEFAULT_BATCH_START_MAX_ITEMS};
    let built = HarvestBuilder::new().build();
    assert_eq!(
        built.batch_start_config.max_items_per_batch,
        DEFAULT_BATCH_START_MAX_ITEMS
    );
    assert_eq!(
        built.batch_start_config.max_total_bytes,
        DEFAULT_BATCH_START_MAX_BYTES
    );
}

#[test]
fn harvest_builder_batch_start_config_overrides_are_propagated() {
    use crate::batch_start::BatchStartConfig;
    let custom = BatchStartConfig {
        max_items_per_batch: 500,
        max_total_bytes: 5 * 1024 * 1024,
    };
    let built = HarvestBuilder::new()
        .batch_start_config(custom.clone())
        .build();
    assert_eq!(built.batch_start_config, custom);
}

#[test]
fn harvest_builder_validates_static_completion_triggers() {
    use crate::completion_trigger::CompletionTrigger;

    // Both source and target registered -> Ok
    let trigger = CompletionTrigger::new("test", "test");
    let result = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .completion_triggers(vec![trigger])
        .try_build();
    assert!(
        result.is_ok(),
        "Expected builder success with registered workflows, got: {result:?}"
    );

    // Unknown source -> Error
    let trigger_bad_source = CompletionTrigger::new("unknown_source", "test");
    let result = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .completion_triggers(vec![trigger_bad_source])
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::UnknownCompletionTriggerWorkflow {
                ref workflow_name,
                role,
                ..
            }) if workflow_name == "unknown_source" && role == "source"
        ),
        "Expected UnknownCompletionTriggerWorkflow error for source, got: {result:?}"
    );

    // Unknown target -> Error
    let trigger_bad_target = CompletionTrigger::new("test", "unknown_target");
    let result = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .completion_triggers(vec![trigger_bad_target])
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::UnknownCompletionTriggerWorkflow {
                ref workflow_name,
                role,
                ..
            }) if workflow_name == "unknown_target" && role == "target"
        ),
        "Expected UnknownCompletionTriggerWorkflow error for target, got: {result:?}"
    );
}

#[test]
fn validate_retention_overrides_registration() {
    use crate::retention::RetentionConfig;
    use std::time::Duration;

    let workflows = vec![fake_workflow_info()]; // registered name: "test"
    let dags = vec!["my_dag".to_string()];

    // Unknown override name -> Err
    let cfg = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("typo_wf", Duration::from_secs(60));
    let result = validate_retention_overrides(&cfg, &workflows, &dags);
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::UnknownRetentionOverrideWorkflow { ref workflow_name, ref registered })
                if workflow_name == "typo_wf" && registered.contains(&"test".to_string())
        ),
        "Expected UnknownRetentionOverrideWorkflow naming the unknown type and listing registered, got: {result:?}"
    );

    // Known registered workflow name -> Ok
    let cfg = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("test", Duration::from_secs(60));
    assert!(validate_retention_overrides(&cfg, &workflows, &dags).is_ok());

    // Known auto-registered DAG workflow name -> Ok
    let cfg = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("my_dag", Duration::from_secs(60));
    assert!(validate_retention_overrides(&cfg, &workflows, &dags).is_ok());

    // Empty overrides -> Ok
    let cfg = RetentionConfig::with_max_age(Duration::from_secs(3600));
    assert!(validate_retention_overrides(&cfg, &workflows, &dags).is_ok());
}

#[test]
fn harvest_builder_rejects_unknown_retention_override() {
    use crate::retention::RetentionConfig;
    use std::time::Duration;

    let cfg = RetentionConfig::with_max_age(Duration::from_secs(3600))
        .with_workflow_override("nope", Duration::from_secs(60));
    let result = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .retention(cfg)
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::UnknownRetentionOverrideWorkflow { ref workflow_name, .. })
                if workflow_name == "nope"
        ),
        "Expected UnknownRetentionOverrideWorkflow naming the unknown type, got: {result:?}"
    );
}

#[test]
fn harvest_builder_rejects_invalid_trigger_condition() {
    use crate::completion_trigger::{CompletionTrigger, TriggerCondition};

    // A structurally valid condition passes try_build.
    let ok_trigger = CompletionTrigger::new("test", "test").with_condition(TriggerCondition::Eq {
        path: "region".into(),
        value: serde_json::json!("EU"),
    });
    let result = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .completion_trigger(ok_trigger)
        .try_build();
    assert!(
        result.is_ok(),
        "Expected builder success with a valid condition, got: {result:?}"
    );

    // A condition over the boundedness caps fails try_build (issue #810).
    let mut over_deep = TriggerCondition::Exists { path: "a".into() };
    for _ in 0..crate::completion_trigger::MAX_CONDITION_DEPTH {
        over_deep = TriggerCondition::All(vec![over_deep]);
    }
    let trigger_id = uuid::Uuid::new_v4();
    let bad_trigger = CompletionTrigger::new("test", "test")
        .with_id(trigger_id)
        .with_condition(over_deep);
    let result = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .completion_trigger(bad_trigger)
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::InvalidCompletionTriggerCondition {
                trigger_id: id,
                ..
            }) if id == trigger_id
        ),
        "Expected InvalidCompletionTriggerCondition, got: {result:?}"
    );

    // A malformed dotted path fails try_build too.
    let bad_path =
        CompletionTrigger::new("test", "test").with_condition(TriggerCondition::Exists {
            path: "a..b".into(),
        });
    let result = HarvestBuilder::new()
        .workflows(vec![fake_workflow_info()])
        .completion_trigger(bad_path)
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::InvalidCompletionTriggerCondition { .. })
        ),
        "Expected InvalidCompletionTriggerCondition for malformed path, got: {result:?}"
    );
}

// --- AC3 / AC5 / AC6: max_workflow_history_events builder tests (issue #493) ---

#[test]
fn builder_max_workflow_history_events_defaults_to_none() {
    let built = HarvestBuilder::new().build();
    assert_eq!(
        built.max_workflow_history_events, None,
        "ceiling must default to None (no ceiling enforced)"
    );
}

#[test]
fn builder_max_workflow_history_events_is_carried_through_build() {
    // Default soft threshold is 10_000; ceiling must be strictly greater.
    let built = HarvestBuilder::new()
        .max_workflow_history_events(Some(50_000))
        .build();
    assert_eq!(built.max_workflow_history_events, Some(50_000));
}

#[test]
fn builder_max_workflow_history_events_none_clears_ceiling() {
    let built = HarvestBuilder::new()
        .max_workflow_history_events(Some(50_000))
        .max_workflow_history_events(None)
        .build();
    assert_eq!(built.max_workflow_history_events, None);
}

#[test]
fn builder_max_workflow_history_events_must_be_strictly_greater_than_soft_threshold() {
    // Default soft threshold is 10_000; a ceiling of 9_999 must fail.
    let result = HarvestBuilder::new()
        .max_workflow_history_events(Some(9_999))
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::HistoryCeilingBelowSoftThreshold {
                ceiling: 9_999,
                threshold: 10_000,
            })
        ),
        "expected HistoryCeilingBelowSoftThreshold but got {result:?}"
    );
}

#[test]
fn builder_max_workflow_history_events_exactly_equal_to_threshold_fails() {
    // Ceiling == soft threshold must also fail (strictly-greater required).
    let result = HarvestBuilder::new()
        .max_workflow_history_events(Some(10_000))
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::HistoryCeilingBelowSoftThreshold {
                ceiling: 10_000,
                threshold: 10_000,
            })
        ),
        "expected HistoryCeilingBelowSoftThreshold for equal values but got {result:?}"
    );
}

#[test]
fn builder_max_workflow_history_events_error_message_is_informative() {
    let err = HarvestBuilder::new()
        .max_workflow_history_events(Some(5_000))
        .try_build()
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("5000"),
        "error message should contain ceiling: {msg}"
    );
    assert!(
        msg.contains("10000"),
        "error message should contain threshold: {msg}"
    );
}

#[test]
fn builder_ceiling_above_custom_soft_threshold_passes() {
    // With a custom soft threshold of 500, a ceiling of 501 must succeed.
    let built = HarvestBuilder::new()
        .history_continue_as_new_threshold(500)
        .max_workflow_history_events(Some(501))
        .build();
    assert_eq!(built.max_workflow_history_events, Some(501));
}

#[test]
fn builder_ceiling_equal_to_custom_soft_threshold_fails() {
    let result = HarvestBuilder::new()
        .history_continue_as_new_threshold(500)
        .max_workflow_history_events(Some(500))
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::HistoryCeilingBelowSoftThreshold {
                ceiling: 500,
                threshold: 500,
            })
        ),
        "expected failure when ceiling == custom threshold, got {result:?}"
    );
}

#[test]
fn builder_completion_callback_default_target_is_stored() {
    use crate::completion_callback::{EventFilter, HostAllowlist};
    let built = HarvestBuilder::new()
        .completion_callback_allowlist(HostAllowlist::new().with_pattern("api.example.com"))
        .completion_callback_default("https://api.example.com/hook", EventFilter::AnyTerminal)
        .build();
    assert_eq!(built.completion_callback_config().default_targets.len(), 1);
    assert_eq!(
        built.completion_callback_config().default_targets[0].url,
        "https://api.example.com/hook"
    );
}

#[test]
fn builder_rejects_a_non_allowlisted_completion_callback_default_target() {
    use crate::completion_callback::EventFilter;
    // No allowlist configured -> every domain host is rejected.
    let result = HarvestBuilder::new()
        .completion_callback_default("https://evil.com/hook", EventFilter::AnyTerminal)
        .try_build();
    // The URL is carried REDACTED to its origin (issue #1274).
    // A completion-callback target often carries a bearer token in its
    // path or query, and this error's `Display` goes to startup logs.
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::CallbackTargetRejected { ref url, .. })
                if url == "https://evil.com/<redacted>"
        ),
        "expected CallbackTargetRejected with a redacted origin, got {result:?}"
    );
}

#[test]
fn builder_redacts_a_credential_bearing_completion_callback_target_in_startup_error() {
    use crate::completion_callback::EventFilter;
    // No allowlist configured -> every domain host is rejected.
    let result = HarvestBuilder::new()
        .completion_callback_default(
            "https://evil.com/hook?token=s3cr3t",
            EventFilter::AnyTerminal,
        )
        .try_build();
    let rendered = result.unwrap_err().to_string();
    assert!(
        rendered.contains("evil.com"),
        "expected the host in the rendered error, got {rendered:?}"
    );
    assert!(
        !rendered.contains("s3cr3t"),
        "credential-bearing query must not reach the rendered error, got {rendered:?}"
    );
}

// ── Audit export (issue #953) ────────────────────────────────────────

#[test]
fn builder_rejects_a_non_allowlisted_audit_export_webhook() {
    // No allowlist configured -> every domain host is rejected. The build
    // FAILS rather than warning: an audit export that silently never
    // delivers is a compliance gap discovered at audit time.
    let result = HarvestBuilder::new()
        .audit_export_webhook("https://evil.com/audit")
        .audit_export_secret(b"k".to_vec())
        .try_build();
    // The URL is carried REDACTED to its origin. A SIEM ingest endpoint's
    // path can be its credential, and this error's Display goes to the
    // startup log (issue #953). The host still identifies what was
    // rejected, which is all the rejection is about.
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::AuditSinkRejected { ref url, .. })
                if url == "https://evil.com/<redacted>"
        ),
        "expected AuditSinkRejected with a redacted origin, got {result:?}"
    );
}

#[test]
fn builder_rejects_a_plain_http_audit_export_webhook_by_default() {
    let result = HarvestBuilder::new()
        .audit_export_allowlist(
            crate::completion_callback::HostAllowlist::new().with_pattern("siem.example.com"),
        )
        .audit_export_webhook("http://siem.example.com/audit")
        .audit_export_secret(b"k".to_vec())
        .try_build();
    assert!(
        matches!(result, Err(HarvestBuilderError::AuditSinkRejected { .. })),
        "audit records name who acted on which tenant; cleartext must be \
         opt-in, got {result:?}"
    );

    // ...and the documented escape hatch works.
    let allowed = HarvestBuilder::new()
        .audit_export_allowlist(
            crate::completion_callback::HostAllowlist::new().with_pattern("siem.example.com"),
        )
        .audit_export_allow_http(true)
        .audit_export_webhook("http://siem.example.com/audit")
        .audit_export_secret(b"k".to_vec())
        .try_build();
    assert!(allowed.is_ok(), "got {allowed:?}");
}

#[test]
fn builder_rejects_an_audit_export_webhook_with_no_hmac_secret() {
    let result = HarvestBuilder::new()
        .audit_export_allowlist(
            crate::completion_callback::HostAllowlist::new().with_pattern("siem.example.com"),
        )
        .audit_export_webhook("https://siem.example.com/audit")
        .try_build();
    assert!(
        matches!(result, Err(HarvestBuilderError::AuditSinkSecretMissing)),
        "HMAC-SHA256 accepts an empty key and emits a signature anyone can \
         recompute, so an unconfigured secret is worse than none -- it must \
         fail the build, got {result:?}"
    );
}

/// A sink of the write ledger stream that names its endpoint.
struct LedgerEndpoint(&'static str);

impl crate::write_ledger::WriteLedgerSink for LedgerEndpoint {
    fn deliver<'a>(
        &'a self,
        _batch: &'a crate::write_ledger::WriteLedgerBatch<'a>,
    ) -> crate::audit_export::SinkFuture<'a> {
        Box::pin(async { crate::audit_export::SinkAttempt::success(200) })
    }

    fn endpoint(&self) -> Option<&str> {
        Some(self.0)
    }
}

fn ledger_posting_to(url: &'static str) -> crate::write_ledger::WriteLedgerConfig {
    let export = crate::write_ledger::WriteLedgerExport::new(
        Arc::new(LedgerEndpoint(url)),
        crate::completion_callback::CallbackSecret::new(b"ledger".to_vec()),
        crate::audit_chain::AuditChainKey::new(vec![7; 32]).expect("a chain key"),
    )
    .expect("an export");
    crate::write_ledger::WriteLedgerConfig::new(
        crate::write_ledger::LedgerCode::new("root-1").expect("a code"),
        crate::ledger_digest::LedgerRoot::generate(),
    )
    .with_export(export)
}

/// Issue #3074: each stream needs its own URL, so a ledger sink on the
/// audit webhook URL fails the build. A distinct URL builds.
#[test]
fn builder_rejects_a_ledger_sink_on_the_audit_webhook_url() {
    let audit = || {
        HarvestBuilder::new()
            .audit_export_allowlist(
                crate::completion_callback::HostAllowlist::new().with_pattern("siem.example.com"),
            )
            .audit_export_webhook("https://siem.example.com/audit")
            .audit_export_secret(b"audit".to_vec())
    };
    let shared = audit()
        .write_ledger(ledger_posting_to("https://siem.example.com/audit"))
        .try_build();
    assert!(
        matches!(
            &shared,
            Err(HarvestBuilderError::LedgerSinkSharesAuditWebhook { url })
                if !url.contains("/audit")
        ),
        "got {shared:?}"
    );
    let distinct = audit()
        .write_ledger(ledger_posting_to("https://siem.example.com/ledger"))
        .try_build();
    assert!(distinct.is_ok(), "got {distinct:?}");
}

#[test]
fn builder_rejects_a_short_audit_chain_key() {
    let result = HarvestBuilder::new()
        .audit_export_chain_key(vec![1_u8; crate::audit_chain::MIN_CHAIN_KEY_BYTES - 1])
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::AuditChainKeyTooShort { len: 31, min: 32 })
        ),
        "got {result:?}"
    );
}

#[test]
fn builder_rejects_a_short_audit_chain_accept_key() {
    let result = HarvestBuilder::new()
        .audit_export_chain_key(vec![1_u8; crate::audit_chain::MIN_CHAIN_KEY_BYTES])
        .audit_export_chain_accept_key(vec![2_u8; 8])
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::AuditChainKeyTooShort { len: 8, min: 32 })
        ),
        "got {result:?}"
    );
}

#[test]
fn builder_keeps_a_full_length_audit_chain_key() {
    let built = HarvestBuilder::new()
        .audit_export_chain_key(vec![1_u8; crate::audit_chain::MIN_CHAIN_KEY_BYTES])
        .try_build()
        .expect("a full-length chain key builds");
    assert_eq!(
        built
            .audit_export_config()
            .chain_key
            .as_ref()
            .map(|k| k.as_bytes().len()),
        Some(crate::audit_chain::MIN_CHAIN_KEY_BYTES)
    );
}

#[test]
fn builder_accepts_an_allowlisted_audit_export_webhook() {
    let built = HarvestBuilder::new()
        .audit_export_allowlist(
            crate::completion_callback::HostAllowlist::new().with_pattern("*.example.com"),
        )
        .audit_export_webhook("https://siem.example.com/harvest/audit")
        .audit_export_secret(b"k".to_vec())
        .audit_export_batch_size(250)
        .try_build()
        .expect("an allowlisted https webhook with a secret must build");
    let config = built.audit_export_config();
    assert!(config.is_enabled());
    assert_eq!(config.effective_batch_size(), 250);
}

#[test]
fn builder_with_no_audit_export_config_is_inert() {
    // AC8: an embedder who never touches the audit-export API gets a
    // config that installs nothing at all.
    let built = HarvestBuilder::new().build();
    let config = built.audit_export_config();
    assert!(!config.is_enabled());
    assert!(config.sink.is_none());
    assert!(config.webhook_url.is_none());
    assert!(config.secret.is_none());
}

/// A custom sink takes precedence over a webhook, so the webhook is dead
/// config that no request can ever reach. Validating it anyway blocked
/// startup on a URL nothing would call (issue #953).
#[test]
fn a_custom_sink_makes_the_webhook_checks_moot() {
    struct Noop;
    impl crate::audit_export::AuditSink for Noop {
        fn deliver<'a>(
            &'a self,
            _batch: &'a crate::audit_export::AuditBatch<'a>,
        ) -> crate::audit_export::SinkFuture<'a> {
            Box::pin(async { crate::audit_export::SinkAttempt::success(200) })
        }
    }

    // A URL that fails the SSRF policy outright, and no secret: both
    // webhook checks would reject this build on their own.
    let built = HarvestBuilder::new()
        .audit_export_webhook("http://169.254.169.254/latest/meta-data")
        .audit_export_sink(Noop)
        .try_build()
        .expect(
            "a custom sink wins, so neither webhook check may block the \
             build on a URL that can never be called",
        );
    let config = built.audit_export_config();
    assert!(config.sink.is_some());
    assert!(config.validate_webhook_url().is_ok());
    assert!(!config.webhook_is_missing_a_secret());
}

/// A rejected sink URL must not carry its credential into the error, which
/// a startup failure writes straight to the logs (issue #953).
#[test]
fn a_rejected_sink_url_is_redacted_in_the_build_error() {
    let err = HarvestBuilder::new()
        .audit_export_webhook(
            "https://http-inputs.attacker.example.com/services/collector/\
             B5A79AAD-D822-46CC-80D1-819F80D7BFB0?index=audit",
        )
        .audit_export_secret(b"k".to_vec())
        .try_build()
        .expect_err("a non-allowlisted host must be rejected");

    let rendered = err.to_string();
    assert!(
        !rendered.contains("B5A79AAD"),
        "the collector token must not reach the startup log: {rendered}"
    );
    assert!(
        !rendered.contains("index=audit"),
        "nor the query string: {rendered}"
    );
    assert!(
        rendered.contains("http-inputs.attacker.example.com"),
        "the host must survive -- it is what the rejection is ABOUT, and \
         an operator cannot act without it: {rendered}"
    );
}

/// The same URL without a sink must still be rejected — the guard above is
/// precedence, not a way to disable SSRF validation.
#[test]
fn the_webhook_checks_still_bite_without_a_sink() {
    let err = HarvestBuilder::new()
        .audit_export_webhook("http://169.254.169.254/latest/meta-data")
        .audit_export_secret(b"k".to_vec())
        .try_build()
        .expect_err("a link-local webhook with no sink must be rejected");
    assert!(
        matches!(err, HarvestBuilderError::AuditSinkRejected { .. }),
        "expected AuditSinkRejected, got {err:?}"
    );

    let err = HarvestBuilder::new()
        .audit_export_allowlist(
            crate::completion_callback::HostAllowlist::new().with_pattern("siem.example.com"),
        )
        .audit_export_webhook("https://siem.example.com/ingest")
        .try_build()
        .expect_err("a webhook with no secret and no sink must be rejected");
    assert!(
        matches!(err, HarvestBuilderError::AuditSinkSecretMissing),
        "expected AuditSinkSecretMissing, got {err:?}"
    );
}

/// The plugin runner publishes the global itself after its build succeeds.
/// So the conversion must not write it at all, not even to have it repaired
/// later (issue #953). A live runtime's scanner ticking mid-build would
/// otherwise export records to a sink that never came into service, and no
/// restore un-sends those.
///
/// Asserts an **absence**, deliberately. `GLOBAL_AUDIT_EXPORT_CONFIG` is a
/// process-wide static. 33 other tests in this binary call
/// `into_worker_parts*`, and each one writes it. A test that asserted some
/// config was still installed afterwards would race them and fail
/// intermittently. The first version of this test failed on CI that way
/// while it passed locally. Another test that installs something else
/// cannot make this claim false: "the global does not hold *this
/// builder's* uniquely identifiable config". So it is stable under any
/// interleaving.
///
/// The complement is deliberately NOT asserted here: a direct core
/// embedder, with no later publish step, still gets its sink installed.
/// That is a *presence* claim about the same global. A serial mutex does
/// not help, because the 33 contending tests do not take it. An attempt
/// failed under `--no-default-features --features db --lib` and passed
/// under `--all-features --lib`, purely on interleaving. A dedicated test
/// binary would isolate it. But no CI command *runs* the crate's
/// standalone test binaries with `db` enabled, so that coverage would be
/// nominal. The runner's `DeferredAuditExportInstall` tests and the
/// production path exercise the behaviour instead.
#[cfg(feature = "db")]
#[test]
fn deferring_the_install_leaves_the_global_untouched_through_conversion() {
    struct Marker;
    impl crate::audit_export::AuditSink for Marker {
        fn deliver<'a>(
            &'a self,
            _batch: &'a crate::audit_export::AuditBatch<'a>,
        ) -> crate::audit_export::SinkFuture<'a> {
            Box::pin(async { crate::audit_export::SinkAttempt::success(200) })
        }
    }

    // A batch size no other test uses, so its presence in the global could
    // only have come from this conversion.
    const FINGERPRINT: i64 = 4_242;

    let built = HarvestBuilder::new()
        .audit_export_sink(Marker)
        .audit_export_secret(b"deferred".to_vec())
        .audit_export_batch_size(FINGERPRINT)
        .build()
        .deferring_audit_export_install();
    assert!(
        built.defer_audit_export_install,
        "the opt-out must set the flag the conversion reads"
    );

    let _parts = built.into_worker_parts_with_extra_state(SharedStateMap::default());

    let installed_batch_size = crate::audit_export::GLOBAL_AUDIT_EXPORT_CONFIG
        .read()
        .expect("lock")
        .as_ref()
        .map(|config| config.batch_size);
    assert_ne!(
        installed_batch_size,
        Some(FINGERPRINT),
        "the conversion must not publish this runtime's sink: a live \
         scanner ticking here would export to a runtime that may never \
         start, and the runner publishes it itself once startup succeeds"
    );
}

#[test]
fn builder_with_no_completion_callback_config_has_empty_defaults() {
    // Identical-behavior guarantee: an embedder who never touches the
    // completion-callback API gets an empty default-target list.
    let built = HarvestBuilder::new().build();
    assert_eq!(
        built.completion_callback_config().default_targets,
        [] as [crate::completion_callback::CallbackTarget; 0]
    );
    assert!(built.completion_callback_config().deliverer.is_none());
}

#[test]
fn builder_completion_callback_secret_and_retry_policy_are_stored() {
    use crate::policy::RetryPolicy;
    use std::time::Duration;
    let built = HarvestBuilder::new()
        .completion_callback_secret(b"shh".to_vec())
        .completion_callback_retry_policy(RetryPolicy::fixed(5, Duration::from_secs(2)))
        .build();
    assert!(built.completion_callback_config().secret.is_some());
    assert_eq!(
        built.completion_callback_config().retry_policy.max_attempts,
        5
    );
}

#[cfg(feature = "wasm-activities")]
#[test]
fn native_activity_shadowing_a_wasm_binding_is_rejected() {
    use crate::wasm_store::WasmActivityRegistration;

    // A native activity with the same name as a WASM activity is ambiguous.
    // The native handler wins in the registry while the WASM binding
    // lingers. `try_build` must reject it, not silently run the guest under
    // native metadata.
    let result = HarvestBuilder::new()
        .wasm_activity(WasmActivityRegistration::new("checksum", vec![1, 2, 3]))
        .activities(vec![make_activity("checksum", None, None)])
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::WasmActivityNameCollision { ref activity })
                if activity == "checksum"
        ),
        "expected WasmActivityNameCollision, got {result:?}"
    );

    // A WASM activity with no native shadow builds fine.
    assert!(
        HarvestBuilder::new()
            .wasm_activity(WasmActivityRegistration::new("checksum", vec![1, 2, 3]))
            .try_build()
            .is_ok(),
        "a lone WASM activity must build"
    );
}

#[cfg(feature = "wasm-activities")]
#[test]
fn duplicate_wasm_activity_registration_is_last_wins() {
    use crate::policy::RetryPolicy;
    use crate::wasm_store::WasmActivityRegistration;
    use std::time::Duration;

    let builder = HarvestBuilder::new()
        .wasm_activity(
            WasmActivityRegistration::new("checksum", vec![1, 1, 1])
                .with_queue("first")
                .with_retry(RetryPolicy::fixed(2, Duration::from_millis(10))),
        )
        .wasm_activity(
            WasmActivityRegistration::new("checksum", vec![2, 2, 2])
                .with_queue("second")
                .with_retry(RetryPolicy::fixed(7, Duration::from_millis(20))),
        );

    // Exactly one registration entry for the name, carrying the LATER bytes.
    let regs: Vec<&(String, Vec<u8>, Option<String>)> = builder
        .wasm_module_registrations
        .iter()
        .filter(|(n, _, _)| n == "checksum")
        .collect();
    assert_eq!(regs.len(), 1, "duplicate name must not keep both blobs");
    assert_eq!(regs[0].1, vec![2, 2, 2], "must retain the later bytes");
}

#[cfg(feature = "wasm-activities")]
fn wasm_publisher() -> ed25519_dalek::SigningKey {
    ed25519_dalek::SigningKey::from_bytes(&[9; 32])
}

#[cfg(feature = "wasm-activities")]
#[test]
fn a_trusted_key_rejects_an_unsigned_wasm_registration() {
    use crate::wasm_store::WasmActivityRegistration;

    let result = HarvestBuilder::new()
        .wasm_trusted_publisher_key(wasm_publisher().verifying_key().to_bytes())
        .wasm_activity(WasmActivityRegistration::new("checksum", vec![1, 2, 3]))
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::WasmModuleSignatureRejected { ref activity, .. })
                if activity == "checksum"
        ),
        "got {result:?}"
    );
}

#[cfg(feature = "wasm-activities")]
#[test]
fn a_trusted_key_rejects_an_invalid_public_key() {
    let bad = (0_u8..=255)
        .map(|b| [b; 32])
        .find(|k| ed25519_dalek::VerifyingKey::from_bytes(k).is_err())
        .expect("an invalid point");
    let result = HarvestBuilder::new()
        .wasm_trusted_publisher_key(wasm_publisher().verifying_key().to_bytes())
        .wasm_trusted_publisher_key(bad)
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::WasmTrustedKeyInvalid { index: 1 })
        ),
        "got {result:?}"
    );
}

#[cfg(feature = "wasm-activities")]
#[test]
fn a_signed_wasm_registration_builds_and_installs_the_policy() {
    use crate::wasm_store::WasmActivityRegistration;

    let bytes = vec![1, 2, 3];
    let signature = crate::wasm_signing::sign_wasm_module(&wasm_publisher(), "checksum", &bytes);
    let built = HarvestBuilder::new()
        .wasm_trusted_publisher_key(wasm_publisher().verifying_key().to_bytes())
        .wasm_activity(WasmActivityRegistration::new("checksum", bytes).with_signature(signature))
        .try_build()
        .expect("a signed module builds");
    let policy = built
        .wasm_store()
        .and_then(|store| store.trust_policy())
        .expect("the store carries the trust policy");
    assert_eq!(policy.len(), 1);
}

#[cfg(feature = "wasm-activities")]
fn wasm_ml_publisher() -> crate::wasm_signing::MlDsaSigningKey {
    crate::wasm_signing::MlDsaSigningKey::from_seed(&[9; 32]).expect("a valid seed")
}

#[cfg(feature = "wasm-activities")]
#[test]
fn an_ml_dsa_signed_wasm_registration_builds_under_an_ml_dsa_requirement() {
    use crate::wasm_signing::{SignatureRequirement, sign_wasm_module_ml_dsa};
    use crate::wasm_store::WasmActivityRegistration;

    let bytes = vec![1, 2, 3];
    let signature =
        sign_wasm_module_ml_dsa(&wasm_ml_publisher(), "checksum", &bytes).expect("signs");
    let built = HarvestBuilder::new()
        .wasm_trusted_ml_dsa_publisher_key(wasm_ml_publisher().public_key_bytes())
        .wasm_signature_requirement(SignatureRequirement::MlDsa)
        .wasm_activity(WasmActivityRegistration::new("checksum", bytes).with_signature(signature))
        .try_build()
        .expect("an ML-DSA signed module builds");
    let policy = built
        .wasm_store()
        .and_then(|store| store.trust_policy())
        .expect("the store carries the trust policy");
    assert_eq!(policy.requirement(), SignatureRequirement::MlDsa);
}

#[cfg(feature = "wasm-activities")]
#[test]
fn an_ml_dsa_requirement_rejects_an_ed25519_only_registration() {
    use crate::wasm_signing::SignatureRequirement;
    use crate::wasm_store::WasmActivityRegistration;

    let bytes = vec![1, 2, 3];
    let signature = crate::wasm_signing::sign_wasm_module(&wasm_publisher(), "checksum", &bytes);
    let result = HarvestBuilder::new()
        .wasm_trusted_publisher_key(wasm_publisher().verifying_key().to_bytes())
        .wasm_trusted_ml_dsa_publisher_key(wasm_ml_publisher().public_key_bytes())
        .wasm_signature_requirement(SignatureRequirement::MlDsa)
        .wasm_activity(WasmActivityRegistration::new("checksum", bytes).with_signature(signature))
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::WasmModuleSignatureRejected { ref reason, .. })
                if reason.contains("requires ml-dsa")
        ),
        "got {result:?}"
    );
}

#[cfg(feature = "wasm-activities")]
#[test]
fn an_invalid_ml_dsa_key_or_an_unmet_requirement_fails_the_build() {
    use crate::wasm_signing::SignatureRequirement;

    let short = wasm_ml_publisher().public_key_bytes()[1..].to_vec();
    let result = HarvestBuilder::new()
        .wasm_trusted_ml_dsa_publisher_key(wasm_ml_publisher().public_key_bytes())
        .wasm_trusted_ml_dsa_publisher_key(short)
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::WasmTrustedMlDsaKeyInvalid { index: 1 })
        ),
        "got {result:?}"
    );
    let result = HarvestBuilder::new()
        .wasm_trusted_publisher_key(wasm_publisher().verifying_key().to_bytes())
        .wasm_signature_requirement(SignatureRequirement::Composite)
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::WasmSignatureRequirementUnmet {
                requirement: SignatureRequirement::Composite
            })
        ),
        "got {result:?}"
    );
}

#[cfg(feature = "wasm-activities")]
#[test]
fn a_trusted_key_set_after_the_registration_still_applies() {
    use crate::wasm_store::WasmActivityRegistration;

    let result = HarvestBuilder::new()
        .wasm_activity(WasmActivityRegistration::new("checksum", vec![1, 2, 3]))
        .wasm_trusted_publisher_key(wasm_publisher().verifying_key().to_bytes())
        .try_build();
    assert!(
        matches!(
            result,
            Err(HarvestBuilderError::WasmModuleSignatureRejected { .. })
        ),
        "got {result:?}"
    );
}

#[cfg(feature = "wasm-activities")]
#[test]
fn a_re_registration_keeps_the_later_signature() {
    use crate::wasm_store::WasmActivityRegistration;

    let later = vec![4, 5, 6];
    let signature = crate::wasm_signing::sign_wasm_module(&wasm_publisher(), "checksum", &later);
    let built = HarvestBuilder::new()
        .wasm_trusted_publisher_key(wasm_publisher().verifying_key().to_bytes())
        .wasm_activity(WasmActivityRegistration::new("checksum", vec![1, 2, 3]))
        .wasm_activity(
            WasmActivityRegistration::new("checksum", later).with_signature(signature.clone()),
        )
        .try_build()
        .expect("the later, signed registration builds");
    assert_eq!(
        built.wasm_module_registrations()[0].2.as_deref(),
        Some(signature.as_str())
    );
}

#[cfg(feature = "wasm-activities")]
#[test]
fn without_a_trusted_key_no_policy_is_installed() {
    use crate::wasm_store::WasmActivityRegistration;

    let built = HarvestBuilder::new()
        .wasm_activity(WasmActivityRegistration::new("checksum", vec![1, 2, 3]))
        .try_build()
        .expect("an unsigned module builds without a policy");
    assert!(
        built
            .wasm_store()
            .and_then(|store| store.trust_policy())
            .is_none()
    );
}
