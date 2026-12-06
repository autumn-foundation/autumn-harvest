//! The `on_startup` hook: start the Harvest runtime.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};

use autumn_web::AppState;
use autumn_web::config::{AutumnConfig, DatabaseConfig};
use autumn_web::error::AutumnError;
use tokio_util::sync::CancellationToken;

use crate::api::HarvestApiState;
use crate::boot::{AdmissionGlobalsGuard, dev_admin_api_is_open};
use crate::config::{HarvestMode, HarvestRuntimeConfig};
use crate::outbox::spawn_workflow_start_outbox_relay;
use crate::runner::{HarvestRunner, HarvestRunnerResources};
use autumn_harvest::WorkflowHandleClient;
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::worker::DbPool;

#[cfg(feature = "webhooks")]
use super::build::ensure_webhook_queue;
#[cfg(feature = "connectors")]
use super::connectors::spawn_connectors;
use super::migrations::embedded_harvest_mode_violated;
use super::migrations::ensure_runtime_migrations;
#[cfg(feature = "webhooks")]
use super::webhook_defaults::WebhookRunDefaults;
#[cfg(feature = "webhooks")]
use super::webhook_defaults::webhook_run_defaults;
use super::{HarvestRuntime, HarvestRuntimeSlot, OutboxRuntime};

/// The application configuration this startup hook should read.
///
/// `state.config()` first, **not** `AutumnConfig::load()`. Re-loading reads
/// `autumn.toml` + `AUTUMN_*` from scratch. It silently ignores any
/// `ConfigLoader` from `AppBuilder::with_config_loader`, the seam autumn-web
/// documents for exactly this. Autumn resolved the database URL through that
/// loader, applied the migrations and built the pool with it. This function
/// then read a *different* config. It refused to start with "requires
/// database.url when harvest.mode is embedded".
///
/// But `state.config()` is not always populated. `autumn_web::test::TestApp`
/// starts from `AutumnConfig::default()`. `AppState::config_arc` falls back to
/// a default when no config extension is present. A harness that supplies its
/// database another way then has an empty `database.url`, while the process
/// environment still carries it. Reading only `state.config()` broke exactly
/// those suites.
///
/// So prefer the config that the app runs on. Fall back to the ambient one
/// **only when the app's own config names no database at all**. The fallback
/// can add a URL where there was none. It can never override one that the
/// embedder resolved, and the `ConfigLoader` fix depends on that.
fn resolve_app_config(state: &AppState) -> AutumnConfig {
    preferred_app_config(state.config(), AutumnConfig::load().ok())
}

/// The choice [`resolve_app_config`] makes, as a pure function of both configs.
///
/// Split out so the rule is unit-testable. The bug it fixes reproduced only
/// inside a live `TestApp` against a Docker-backed database. That is the
/// slowest place to notice a one-line policy change.
pub(super) fn preferred_app_config(
    from_state: AutumnConfig,
    ambient: Option<AutumnConfig>,
) -> AutumnConfig {
    if from_state.database.url.is_some() {
        return from_state;
    }
    match ambient {
        Some(ambient) if ambient.database.url.is_some() => ambient,
        // Neither names a database. Return the app's own config. The caller
        // then reports the invariant it cares about, not a difference between
        // two empty configs. That invariant is "requires database.url when
        // harvest.mode is embedded".
        _ => from_state,
    }
}

/// Announce an unauthenticated management API at startup (issue #1284).
///
/// In the `dev` profile with no declared auth boundary, a caller with no
/// session cookie reaches every admin route. That lets the quickstart's
/// documented `harvest preflight` step work with no manual credential setup.
/// `set_deployment_profile` has always documented this posture. It is
/// deliberate, but never silent. An operator who left a `dev`-profile process
/// on a shared interface should learn it from the log, not from an incident.
/// The message names the two ways out.
///
/// A free function makes the exact predicate unit-testable without an
/// `AppState`. Two failures matter. The warning can fire for a profile that is
/// *not* open, which is noise that operators learn to ignore. Or it can stay
/// quiet for one that is open.
fn warn_if_dev_admin_api_is_open(profile: &str, auth_boundary_present: bool) {
    if dev_admin_api_is_open(profile, auth_boundary_present) {
        tracing::warn!(
            "AUTUMN_PROFILE=dev with no HarvestPlugin::api_with_auth(..) boundary: the Harvest \
             management API (including every /admin route, every mutating route and the Vantage \
             dashboard) is reachable UNAUTHENTICATED by any caller that can open a socket to this \
             process. This is the documented dev-profile posture and is what lets `harvest \
             preflight` run against a local quickstart app. Do not expose this process beyond \
             localhost. To close it, configure HarvestPlugin::api_with_auth(path, middleware), or \
             run a non-dev AUTUMN_PROFILE (where the API fails closed unless \
             allow_unauthenticated_mutations() is set)."
        );
    }
}

#[allow(clippy::too_many_lines, clippy::unused_async)]
pub(super) async fn start_harvest_runtime(
    state: &AppState,
    slot: &Arc<Mutex<HarvestRuntimeSlot>>,
    api_state: &HarvestApiState,
) -> autumn_web::AutumnResult<()> {
    // Issue #1812: a new start ends an old drain. autumn-web marks its probe
    // state at SIGTERM, before the shutdown hook runs, so readiness reads it.
    api_state.end_draining();
    api_state.link_host_probes(state.probes().clone());
    api_state.set_deployment_profile(state.profile().to_string());
    api_state.set_admin_auth_session_key(state.auth_session_key());
    warn_if_dev_admin_api_is_open(state.profile(), api_state.admin_auth_boundary());
    crate::boot::warn_if_mutation_opt_out_is_open(
        state.profile(),
        api_state.admin_auth_boundary(),
        api_state.allow_unauthenticated_mutations(),
    );
    let app_config = resolve_app_config(state);
    let harvest_config = HarvestRuntimeConfig::load()
        .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?;
    // Set the TLS key exchange policy before the first TLS connection of
    // the boot (issue #2866).
    autumn_harvest::pq_tls::set_config_policy(harvest_config.tls.key_exchange);
    // Issue #1291 backstop: the dev runtime already refused a non-embedded
    // ambient mode before this plugin was even built. This only fires if
    // ambient configuration changed in the narrow window since that check.
    if embedded_harvest_mode_violated(
        api_state.require_embedded_harvest_mode(),
        harvest_config.mode,
    ) {
        return Err(AutumnError::service_unavailable_msg(format!(
            "harvest dev runtime requires embedded Harvest storage, but ambient configuration \
             now resolves harvest.mode to {:?}. This should be unreachable: the dev runtime's \
             own startup gate already refuses this case, so ambient configuration must have \
             changed since that check",
            harvest_config.mode
        )));
    }
    // The build of a SQLite app read a split or external mode. A mode that
    // changed since then would need the SQLite path, which this build did
    // not mount (issue #2472).
    #[cfg(feature = "sqlite")]
    if crate::sqlite::backend_for(harvest_config.mode) == crate::sqlite::Backend::Sqlite {
        return Err(AutumnError::service_unavailable_msg(format!(
            "harvest.mode changed to {:?} after the build. Restart the app",
            harvest_config.mode
        )));
    }
    let workflow_result_notification_url = harvest_database_url(&app_config, &harvest_config)?;
    api_state.set_health_requires_shard_readiness(harvest_config.readiness.require_shard_readiness);
    api_state
        .set_workflow_result_notification_database_url(workflow_result_notification_url.clone());
    ensure_runtime_migrations(state.profile(), &app_config, &harvest_config).await?;

    let runtime_state = state.clone();
    let app_pool = crate::state::app_postgres_pool(state);
    let harvest_pool = resolve_harvest_pool(state, &harvest_config)?;
    #[cfg(feature = "sqlite")]
    probe_harvest_pool(&harvest_pool).await;
    let router = ShardRouter::single();

    let (builder, cost_deferral, runtime_already_started, hosted, switches) = {
        let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
        (
            guard.builder.take(),
            guard.cost_deferral.clone(),
            guard.runtime.is_some(),
            guard.hosted.clone(),
            guard.switches,
        )
    };
    #[cfg(feature = "connectors")]
    let connector_registrations = {
        let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut guard.connectors)
    };

    if runtime_already_started {
        tracing::warn!("harvest runtime already started; skipping duplicate startup");
        return Ok(());
    }

    let Some(builder) = builder else {
        return Err(AutumnError::service_unavailable_msg(
            "harvest plugin builder was already consumed",
        ));
    };

    #[allow(unused_mut)]
    let mut builder = builder;
    #[cfg(feature = "webhooks")]
    {
        #[allow(unused_imports)]
        use crate::webhook::{
            __autumn_activity_info_deliver_webhook, __autumn_workflow_info_webhook_delivery,
            deliver_webhook, webhook_delivery,
        };
        builder = builder
            .workflows(autumn_harvest::prelude::workflows![webhook_delivery])
            .activities(autumn_harvest::prelude::activities![deliver_webhook]);

        ensure_webhook_queue(&mut builder);
    }

    // Issue #796: the build registered the synthetic canary, if enabled.

    // The autumn cost signal holds the deferrable activity types
    // (autumn#1720). `try_build` validates the names.
    cost_deferral.apply(&mut builder, state);

    let mut built = builder
        .try_build()
        .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?;
    // Issue #2479: a queue typo stops the boot before the gate load below.
    crate::runner::resolve_worker_queues(
        &built.worker_config().queues,
        &harvest_config,
        crate::worker_queues::role_pin(state.role()).as_deref(),
    )?;

    // Issue #944: capture what the connector consumer loops need before
    // `built` is moved into the runner. `metrics` is Arc-identical to the
    // recorder the workers use, so connector samples land in the same sink.
    #[cfg(feature = "connectors")]
    let (built_metrics, built_workflow_infos) = (
        Arc::clone(&built.telemetry().metrics),
        built.workflow_infos().to_vec(),
    );

    // Copy the builder limits into the API state. `HarvestEmbedding` runs the
    // same step, so the two boot paths serve the same limits (issue #1613).
    crate::boot::mirror_built_config(api_state, &mut built);
    // `Plugin::build` mirrors the read-path decode codec registry (issue
    // #608) with its opt-in flag, not here. So it is in place before the
    // HTTP server binds.

    // `PreparedHarvestRuntime::build`, inside `HarvestRunner::start`,
    // captures the effective runtime configuration of `GET /admin/config`
    // (issue #695). It rides on the resulting `HarvestApiRuntime`. So each
    // deployment that installs that runtime has it, the plugin web-app path
    // and the standalone runner alike. No `set_effective_config` call is
    // needed.

    state.insert_extension(harvest_config.outbox.clone());
    state.insert_extension(router.clone());

    // Issue #618: load the persisted active gates into the gate-cache
    // snapshot first. This runs BEFORE the cache Arc goes to the global
    // static. It also runs BEFORE `HarvestRunner::start` spawns the worker
    // poll loops and the timeout scanner. Those fire completion-trigger,
    // debounce, throttle and event-batch starts. Otherwise a scanner tick or a
    // completion trigger in the boot window would run `check_cached()` against
    // an EMPTY snapshot and PROCEED. It would then bypass the persisted
    // Fleet, queue and name gates, uncounted. This runs on `harvest_pool`,
    // because that pool moves into `runner_resources` on the next line. The
    // runner's storage pool (`harvest_db_pool`) wraps the same underlying
    // pool. So the workers see the snapshot loaded here.
    //
    // If the boot load FAILS (a real gate-DB outage at boot), the snapshot
    // stays empty and `check_cached()` proceeds. That is the same documented,
    // bounded caveat as a mid-run fail-closed with no cached match. Boot-load
    // failure deliberately does NOT block-drop, because that brings back an
    // earlier permanent-drop bug. The direct HTTP start path still fails
    // closed through `check()`.
    crate::boot::load_boot_admission_gates(api_state, &harvest_pool).await;

    let mut runner_resources = HarvestRunnerResources::new(harvest_pool)
        .with_app_state(runtime_state.clone())
        .with_shard_router(router);
    if let Some(app_pool) = app_pool.as_ref() {
        runner_resources = runner_resources.with_app_pool(app_pool.clone());
    }
    let payload_codecs = built.payload_codecs().clone();
    let query_handlers = built.query_handlers().to_vec();
    let update_handlers = built.update_handlers().to_vec();
    let max_workflow_input_bytes = built.max_workflow_input_bytes;
    let max_workflow_execution_timeout = built.max_workflow_execution_timeout;
    let max_workflow_chain_timeout = built.max_workflow_chain_timeout;
    let max_workflow_attempts = built.max_workflow_attempts;
    let max_workflow_start_delay = built.max_workflow_start_delay;
    let max_signal_payload_bytes = built.max_signal_payload_bytes;
    let query_timeout = built.worker_config().query_timeout;
    let default_debounce_max_wait = built.worker_config().default_debounce_max_wait;
    // Issue #763: the transactional-start dedup window honors the operator's
    // `HarvestBuilder::start_idempotency_window`, not a hardcoded default.
    // The HTTP start route and the purge scanner use the same value. See
    // `api_state.set_start_idempotency_window` and
    // `start_idempotency::set_purge_window_secs`.
    let start_idempotency_window = built.start_idempotency_window;
    // Pre-flight: reject a multi-shard WorkerConfig before spawning any background
    // tasks.  The plugin configures WorkflowHandleClient with only shard-0's
    // LISTEN/NOTIFY URL; workflows hashed to non-zero shards would fail
    // wait/result/SSE paths.  Checking here avoids spawning worker/scheduler/batch
    // tasks that would need to be immediately stopped on error.
    if let Some(sp) = built.worker_config().sharded_pool.as_ref() {
        let shard_count = sp.iter_shards().count();
        if shard_count > 1 {
            return Err(AutumnError::service_unavailable_msg(format!(
                "HarvestPlugin does not support multi-shard deployments: the configured \
                 sharded pool spans {shard_count} shards but only shard-0's LISTEN/NOTIFY \
                 notification URL is available; workflows hashed to non-zero shards would \
                 fail wait/result/SSE paths. Use HarvestRunner::start with \
                 HarvestRunnerResources::with_sharded_pool and a WorkflowHandleClient \
                 configured with per-shard notification URLs instead."
            )));
        }
    }

    // Issue #700 AC4: boot-time orphaned-workflow-type reachability gate.
    // Run it HERE — BEFORE `HarvestRunner::start` spawns the worker poll loop
    // and the scanners, and before any admission global is published.
    // Under `orphaned_workflows = fail` + `worker_enabled`, a worker spawned by
    // `HarvestRunner::start` can CLAIM and terminally FAIL an orphaned-type
    // execution (no registered handler -> WorkflowFailed + FAILED state). It can
    // do so in the boot window, before an after-the-fact abort tears the runner
    // down. That defeats the protective purpose of the gate. Placing the gate
    // before any task can be claimed closes that window. On Abort the function
    // returns `Err` with nothing to tear down. No runner, gate refresh or
    // outbox is spawned yet, and no admission global is published.
    //
    // The gate lives in `runner::run_startup_orphan_gate` (issue #1128).
    // `HarvestRunner::start` also calls it, so the STANDALONE embedder path
    // gets the identical fail-fast. With one implementation, the two boot
    // paths cannot drift. That covers the registered-set union, the pool
    // precedence, the decision table and the operator-facing messages.
    // Everything it needs exists before the runner starts. `built` gives the
    // workflow names UNION the unified-DAG names. `runner_resources` gives the
    // pool the runner will resolve, plus the router. The gate is READ-ONLY
    // and installs no process global. So an aborting gate is side-effect-free
    // (issue #700).
    //
    // `runner_resources` is marked below with `with_startup_orphan_gate_already_run()`
    // so `HarvestRunner::start` does not repeat the scan for this boot.
    crate::runner::run_startup_orphan_gate(
        harvest_config.startup.orphaned_workflows,
        &built,
        &runner_resources,
    )
    .await?;

    // Issue #618: publish the SAME gate-cache Arc as the management API into
    // the process-global static. Do it BEFORE `HarvestRunner::start` spawns
    // the worker poll loops and the timeout scanner. Those fire
    // completion-trigger, debounce, throttle and event-batch starts. The
    // snapshot already holds the persisted gates, loaded before `harvest_pool`
    // moved. The background refresh loop mutates this Arc in place. So it
    // already carries the boot-time gates, and one publish is enough.
    // An RAII guard publishes it. Any early-return error after this point
    // clears the globals. They never point at a failed startup's stale cache
    // or recorder. `.commit()` defuses the guard on success.
    let mut admission_guard = AdmissionGlobalsGuard::publish_gate_cache(api_state.gate_cache());
    // Issue #618: publish the SAME metrics recorder as the workers and
    // scanners. Then the completion-trigger block path counts a block even when
    // its caller passes `metrics: None`. The cancel, terminate and
    // parent-close-cascade paths do that, and rely on the process-global
    // recorder. Publish it BEFORE `HarvestRunner::start` spawns the worker
    // poll loops and the timeout scanner, as for the gate cache. Otherwise a
    // block on one of those paths in the boot window would find
    // `global_admission_metrics() == None`. It would then silently drop the
    // `harvest.admission.blocked` count. `built.telemetry().metrics` is the
    // same `Arc<dyn MetricsRecorder>` that the registry hands the workers.
    // Both come from `built.telemetry` via `into_worker_parts_with_extra_state`.
    // So this counts through the same sink as the runner-derived accessor.
    // `built` is still owned here, and `HarvestRunner::start` consumes it next.
    // The RAII guard clears BOTH globals on any early-return error. It keeps
    // both only on `.commit()`.
    admission_guard.publish_metrics(std::sync::Arc::clone(&built.telemetry().metrics));

    let runner = HarvestRunner::start(
        built,
        &harvest_config,
        // The gate above already ran for this boot (issue #1128). The Autumn
        // background tasks run the loops.
        runner_resources
            .with_startup_orphan_gate_already_run()
            .with_hosted_loops(hosted.clone()),
    )
    .await?;
    // The Autumn tasks start after this hook. Each one must find its loop.
    hosted.check_placement(switches, state.role());
    let harvest_db_pool = runner.storage_pool();
    // Defense-in-depth: the pre-flight above catches WorkerConfig::with_sharded_pool;
    // this catches any future path that sets runner_resources.sharded_pool.
    // runner.stop().await cancels the spawned tasks before propagating the error so
    // the process is not left with orphaned background tasks.
    let shard_count = harvest_db_pool.iter_shards().count();
    if shard_count > 1 {
        runner.stop().await;
        return Err(AutumnError::service_unavailable_msg(format!(
            "HarvestPlugin does not support multi-shard deployments: the resolved pool spans \
             {shard_count} shards but only shard-0's LISTEN/NOTIFY notification URL is \
             configured; workflows hashed to non-zero shards would fail wait/result/SSE paths. \
             Use HarvestRunner::start with HarvestRunnerResources::with_sharded_pool and a \
             WorkflowHandleClient with per-shard notification URLs instead."
        )));
    }
    let workflow_handle_client = WorkflowHandleClient::new(
        harvest_db_pool.sharded_pool().clone(),
        runner.api_runtime().router().clone(),
        [(
            harvest_db_pool.sharded_pool().default_shard(),
            workflow_result_notification_url,
        )],
    )
    .with_codecs(payload_codecs)
    .with_shared_state(runner.api_runtime().registry().shared_state())
    .with_handlers(query_handlers, update_handlers)
    // Issue #763: the in-process transactional start API reads the registered
    // `WorkflowInfo`s, as the HTTP start route does. It resolves defaults
    // (execution_timeout, sla, concurrency key) and the published input-schema
    // validation.
    //
    // Issue #763: `transactional_client_workflows` filters out unified DAGs.
    // Its doc comment gives the full rationale.
    .with_workflows(transactional_client_workflows(
        runner.api_runtime().registry().workflows.values(),
        runner.api_runtime().registered_dag_names(),
    ))
    // Issue #763: `POST /workflows/{name}/start` resolves its default queue
    // from this SAME runtime-carried queue list. So a start with no explicit
    // `TransactionalStartOptions::queue_name` lands on a queue that this
    // fleet's workers poll. It does not use the process-global default, which
    // can be unset or stale.
    .with_queues(runner.api_runtime().queues().iter().map(String::as_str))
    // Issue #2387: the registry's run-default overrides apply here too.
    .with_run_defaults(Arc::clone(runner.api_runtime().registry().run_defaults()))
    .with_max_workflow_input_bytes(max_workflow_input_bytes)
    .with_max_workflow_execution_timeout(max_workflow_execution_timeout)
    .with_max_workflow_chain_timeout(max_workflow_chain_timeout)
    .with_max_workflow_start_delay(max_workflow_start_delay)
    .with_max_signal_payload_bytes(max_signal_payload_bytes)
    .with_query_timeout(query_timeout)
    .with_history_policy(runner.api_runtime().registry().history_policy())
    .with_default_debounce_max_wait(default_debounce_max_wait)
    .with_max_workflow_attempts(max_workflow_attempts)
    // Issue #763: use the operator-configured idempotency window for
    // transactional-start dedup, matching the HTTP start route.
    .with_start_idempotency_window(start_idempotency_window)
    // Issue #684: wire the engine recorder so the in-process typed-update path
    // emits harvest.update.admitted, matching the HTTP/UI admission paths.
    .with_metrics(runner.api_runtime().registry().telemetry().metrics.clone());
    state.insert_extension(harvest_db_pool.clone());
    state.insert_extension(runner.api_runtime().registry().clone());

    #[cfg(feature = "webhooks")]
    let client = workflow_handle_client.clone();
    state.insert_extension(workflow_handle_client);

    #[cfg(feature = "webhooks")]
    {
        tracing::info!("HarvestPlugin: inserting WebhookDelegateExt into AppState extensions");
        let delegate = std::sync::Arc::new(
            move |state: &AppState,
                  sub: autumn_web::webhook_outbound::WebhookSubscription,
                  log: autumn_web::webhook_outbound::WebhookDeliveryLog| {
                let client = client.clone();
                let harvest_db = state.extension::<crate::state::HarvestDbPool>();

                let registry =
                    state.extension::<std::sync::Arc<autumn_harvest::worker::HandlerRegistry>>();
                // Metrics recorder for the admission-gate block counter (issue #618).
                // Best-effort: absent only in a degenerate boot window where the
                // registry extension is not installed yet.
                let metrics = registry
                    .as_ref()
                    .map(|r| std::sync::Arc::clone(&r.telemetry().metrics));
                // Issue #1243: `input` above is payload-bearing. Fall back to
                // the identity registry only in the boot window where the
                // registry extension is not yet installed.
                let codecs = registry
                    .as_ref()
                    .map(|r| r.payload_codecs().clone())
                    .unwrap_or_default();
                let WebhookRunDefaults {
                    owner,
                    runbook_url,
                    severity,
                    execution_timeout,
                    chain_execution_timeout,
                    sla,
                    retry_policy: webhook_retry_policy,
                } = webhook_run_defaults(registry.as_deref().map(std::sync::Arc::as_ref));
                // The start caps each value at its fleet ceiling. It clamps
                // the SLA to the capped timeout. The chain ceiling is also
                // the default chain cap.
                let ceiling = |d: Option<std::time::Duration>| {
                    d.map(|d| {
                        autumn_harvest::time::from_std_bounded(d)
                            .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
                    })
                };
                let max_execution_timeout_ceiling =
                    ceiling(client.max_workflow_execution_timeout());
                let max_workflow_chain_timeout_ceiling =
                    ceiling(client.max_workflow_chain_timeout());

                Box::pin(async move {
                    let workflow_id = format!("webhook-delivery-{}", log.id);
                    let shard =
                        client.pick_shard_for_new_workflow("webhook_delivery", &workflow_id);
                    let exec_id = autumn_harvest::types::ExecutionId::new_for_shard(shard);

                    // Acquire the target-shard connection first: the admission
                    // decision below needs a read-only existence check, and
                    // `start_or_load` reuses the same connection.
                    let Some(harvest_db) = harvest_db else {
                        return Err(autumn_web::error::AutumnError::internal_server_error_msg(
                            "HarvestDbPool not found on AppState extensions",
                        ));
                    };
                    let pool = harvest_db.pool_for(shard).clone();
                    // Issue #1823: fence-aware, as this start can run inside a
                    // fenced handler.
                    let mut conn = autumn_harvest::replication::fenced_checkout(&pool)
                        .await
                        .map_err(|e| {
                            autumn_web::error::AutumnError::internal_server_error_msg(e.to_string())
                        })?;

                    // Issue #618: the OUTBOUND webhook-delivery producer is
                    // gated as a FRESH in-process start. An idempotent RETRY for the same
                    // webhook log (deterministic workflow id `webhook-delivery-{log.id}`,
                    // `AllowDuplicate` reuse) does NOT admit a fresh run. `start_or_load`
                    // just LOADS the existing execution. Gating that retry would wrongly
                    // block a non-admission and inflate the block counter.
                    //
                    // An UNLOCKED `try_load_by_key` check is not enough: it has a TOCTOU.
                    // The existing run can seal (CONTINUED_AS_NEW / TERMINATED) between
                    // the read-only check and `start_or_load`. The core start path (default
                    // `AllowDuplicate`) then admits a FRESH replacement. The unlocked check
                    // has already decided to skip the gate, so that fresh start slips an
                    // active gate uncounted.
                    //
                    // The gate-skip decision therefore follows the create-vs-attach
                    // decision of `start_or_load`. `gate_checked_start_or_load` locks the
                    // existing active run (`FOR UPDATE`), so it cannot seal underneath. It
                    // decides the gate on that LOCKED state and runs `start_or_load` in the
                    // SAME transaction. A live run is attached and skips the gate. A fresh
                    // create for a sealed or absent run is gated: a matching gate blocks
                    // and counts, and the fail-closed sentinel blocks a fresh start.
                    let start_params = autumn_harvest::execution::StartWorkflowParams {
                        reuse_policy: autumn_harvest::WorkflowIdReusePolicy::default(),
                        concurrency_on_conflict:
                            autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
                        priority: autumn_harvest::prelude::Priority::default(),
                        max_workflow_input_bytes,
                        owner,
                        runbook_url,
                        severity,
                        execution_timeout,
                        max_execution_timeout_ceiling,
                        chain_execution_timeout,
                        max_workflow_chain_timeout_ceiling,
                        sla,
                        workflow_retry_policy: webhook_retry_policy,
                        max_workflow_attempts_ceiling: client.max_workflow_attempts(),
                        start_source: autumn_harvest::StartSource::Api,
                        ..autumn_harvest::execution::StartWorkflowParams::new(
                            "webhook_delivery",
                            &workflow_id,
                            exec_id,
                            serde_json::json!({
                                "subscription_id": sub.id,
                                "topic": log.topic,
                                "payload": log.payload,
                            }),
                            "webhooks",
                        )
                    };

                    // The core start path expects a `+ Send + Sync` reference, so
                    // coerce the recorder. The outbox relay passes it the same way.
                    let metrics_ref = metrics.as_ref().map(|m| {
                        m.as_ref()
                            as &(dyn autumn_harvest::telemetry::MetricsRecorder + Send + Sync)
                    });

                    // Issue #618, PR #1014: the core start primitive enforces the
                    // gate AUTHORITATIVELY. With `Some(GateMode::CheckCached)`,
                    // `_collect` applies the gate iff it will CREATE a new execution.
                    // An idempotent `AllowDuplicate` retry that attaches to or reloads
                    // an existing run admits nothing, so it is never gated. The
                    // primitive blocks and counts a genuinely fresh admission. That
                    // includes a seal-race replacement, caught under its `FOR UPDATE`
                    // lock. This uses `CheckCached`, not the fail-closed `Check`. The
                    // outbound webhook delivery continues already-committed work. A
                    // boot or DB blip that it cannot retry past must not drop it
                    // permanently.
                    match autumn_harvest::execution::start_or_load_workflow_execution_with_metrics_and_codecs(
                        &mut conn,
                        start_params,
                        metrics_ref,
                        Some(autumn_harvest::admission_gate::GateMode::CheckCached),
                        &codecs,
                    )
                    .await
                    {
                        Ok(_started) => Ok(()),
                        Err(autumn_harvest::HarvestError::AdmissionBlocked { reason, .. }) => {
                            // The primitive already recorded the block count.
                            tracing::info!(
                                reason = %reason,
                                "admission gate active; blocking outbound webhook_delivery start"
                            );
                            Err(autumn_web::error::AutumnError::internal_server_error_msg(
                                format!(
                                    "admission gate active; webhook_delivery start blocked ({reason})"
                                ),
                            ))
                        }
                        Err(e) => Err(autumn_web::error::AutumnError::internal_server_error_msg(
                            format!("failed to start Harvest webhook workflow: {e}"),
                        )),
                    }
                })
                    as std::pin::Pin<
                        Box<dyn std::future::Future<Output = autumn_web::AutumnResult<()>> + Send>,
                    >
            },
        );
        state.insert_extension(autumn_web::webhook_outbound::WebhookDelegateExt(delegate));
    }

    api_state.install_storage_pool(harvest_db_pool.clone());

    // issue #377: spawn background gate-cache refresh (≤2 s p95 cross-replica propagation).
    // The load-shed sampler takes its registry data from the runtime here, not
    // from `api_state.install(...)` below, so its first tick cannot race the
    // install (issue #1794).
    let gate_refresh = Some(crate::boot::spawn_gate_refresh(
        api_state,
        &harvest_db_pool,
        &runner.api_runtime(),
    ));

    let outbox = app_pool.as_ref().and_then(|_| {
        if harvest_config.outbox.enabled {
            let shutdown = CancellationToken::new();
            let handle =
                spawn_workflow_start_outbox_relay(runtime_state.clone(), shutdown.child_token());
            Some(OutboxRuntime { shutdown, handle })
        } else {
            None
        }
    });
    api_state.install(runner.api_runtime());

    // The orphaned-workflow-type gate (issues #700 AC4, #1128) runs before
    // `HarvestRunner::start` spawns any worker. So with a `fail` action, no
    // worker can claim and terminally fail an orphaned run before the abort.

    // Issue #944: spawn the connector loops after `api_state.install(...)`.
    // Then the first message that a connector pulls can reach the dispatch
    // path.
    #[cfg(feature = "connectors")]
    let connectors = if connector_registrations.is_empty() {
        Vec::new()
    } else {
        let sink: std::sync::Arc<dyn crate::connector::DeadLetterSink> = std::sync::Arc::new(
            crate::connector::PostgresDeadLetterSink::new(harvest_db_pool.clone_inner()),
        );
        spawn_connectors(
            &connector_registrations,
            api_state,
            &built_metrics,
            &built_workflow_infos,
            &sink,
        )
    };

    {
        let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
        guard.runtime = Some(HarvestRuntime {
            runner,
            outbox,
            gate_refresh,
            #[cfg(feature = "connectors")]
            connectors,
        });
    }

    // Startup succeeded, so keep the published admission globals (issue #618).
    // `stop_harvest_runtime` clears them, ptr-eq guarded, on shutdown.
    admission_guard.commit();
    Ok(())
}

/// Workflows to expose on the in-process transactional-start client, with
/// unified DAGs excluded (issue #763).
///
/// A unified DAG's shadow `WorkflowInfo` (issue #256) lives in
/// `registry.workflows` beside ordinary workflows. But
/// `POST /workflows/{name}/start` rejects a DAG name and points callers at
/// `POST /dags/{name}/trigger`. Only that path runs `trigger_unified_dag`'s
/// pause and `max_active_runs` admission checks and schedule bookkeeping.
/// If every registry workflow passed through, `start_workflow_transactional`
/// could start a paused or capacity-saturated DAG as an ordinary execution.
/// It would silently bypass those checks.
///
/// This filters on the same `registered_dag_names()` set that
/// `HarvestApiRuntime::is_registered_dag` checks for the HTTP route. So the
/// transactional client never registers a DAG name. A caller that names one
/// is rejected like any other unregistered workflow name. A pure function
/// makes the exclusion unit-testable without a plugin or a database.
pub(super) fn transactional_client_workflows<'a>(
    workflows: impl Iterator<Item = &'a WorkflowInfo>,
    registered_dag_names: &HashSet<String>,
) -> Vec<WorkflowInfo> {
    workflows
        .filter(|info| !registered_dag_names.contains(info.name))
        .cloned()
        .collect()
}

/// Check one connection of the Postgres Harvest pool of a SQLite app
/// (issue #2472).
///
/// The pool connects lazily, so a bad URL or certificate shows only at the
/// first query. The probe logs it at boot. Its TLS rules differ from those of
/// the migrator: `sslmode=require` checks the certificate, and `sslrootcert`
/// is not read. The log names the remedy.
#[cfg(feature = "sqlite")]
async fn probe_harvest_pool(pool: &DbPool) {
    if let Err(error) = pool.get().await {
        tracing::error!(
            %error,
            "cannot connect to harvest.database.url. On a SQLite app, sslmode=require checks \
             the server certificate, and sslrootcert is not read: set SSL_CERT_FILE for a \
             private CA (autumn-harvest#2472)"
        );
    }
}

pub(super) fn resolve_harvest_pool(
    state: &AppState,
    config: &HarvestRuntimeConfig,
) -> autumn_web::AutumnResult<DbPool> {
    match config.mode {
        HarvestMode::Embedded => crate::state::app_postgres_pool(state).ok_or_else(|| {
            AutumnError::service_unavailable_msg("autumn-harvest requires a configured database")
        }),
        HarvestMode::Split | HarvestMode::External => {
            let database = DatabaseConfig {
                url: config.database.url.clone(),
                ..DatabaseConfig::default()
            };
            crate::state::create_postgres_pool(&database)
                .map_err(AutumnError::service_unavailable_msg)?
                .ok_or_else(|| {
                    AutumnError::service_unavailable_msg(
                        "harvest.database.url must resolve to a dedicated database pool",
                    )
                })
        }
    }
}

pub(super) fn harvest_database_url(
    app_config: &AutumnConfig,
    config: &HarvestRuntimeConfig,
) -> autumn_web::AutumnResult<String> {
    match config.mode {
        HarvestMode::Embedded => app_config.database.url.clone().ok_or_else(|| {
            AutumnError::service_unavailable_msg(
                "autumn-harvest requires database.url when harvest.mode is embedded",
            )
        }),
        HarvestMode::Split | HarvestMode::External => config.database.url.clone().ok_or_else(|| {
            AutumnError::service_unavailable_msg(
                "harvest.database.url must be configured when harvest.mode is split or external",
            )
        }),
    }
}

#[cfg(test)]
mod sqlite_split_tests {
    #[cfg(feature = "sqlite")]
    use super::*;
    use crate::plugin::migrations::app_outbox_set_applies;

    /// The outbox set is Postgres SQL. A SQLite app database cannot apply
    /// it, so a SQLite build never registers it (issue #2472).
    #[test]
    fn the_outbox_set_goes_to_a_postgres_app_database_only() {
        assert_eq!(app_outbox_set_applies(), !cfg!(feature = "sqlite"));
    }

    /// Split mode on a SQLite app builds its own Postgres pool. The app
    /// state has no Postgres pool to lend (issue #2472).
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn split_mode_on_a_sqlite_app_builds_its_own_pool() {
        let state = AppState::for_test();
        let config = HarvestRuntimeConfig {
            mode: HarvestMode::Split,
            database: crate::config::HarvestDatabaseConfig {
                url: Some("postgres://harvest:harvest@localhost:5432/harvest".to_owned()),
            },
            ..HarvestRuntimeConfig::default()
        };
        let pool = resolve_harvest_pool(&state, &config).expect("a dedicated pool");
        assert_eq!(pool.status().max_size, 10);
        assert!(crate::state::app_postgres_pool(&state).is_none());

        let embedded = HarvestRuntimeConfig::default();
        assert!(resolve_harvest_pool(&state, &embedded).is_err());
    }
}
