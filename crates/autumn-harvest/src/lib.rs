//! Durable workflow orchestration engine core.

// Issue #1821: one bad row can stop the same scanner loop on every replica.
// Non-test code returns an error instead. Each remaining site carries an
// `expect` attribute with its reason. Whole-module exceptions are on `mod` items.
#![warn(clippy::expect_used, clippy::unwrap_used)]

/// Embedded migrations for the harvest engine schema.
///
/// Downstream crates (such as `autumn-harvest-plugin`) should consume this
/// const instead of invoking `diesel_migrations::embed_migrations!()` against
/// this crate's path. Proc-macro path arguments resolve at the *consumer's*
/// compile-time location. That does not survive `cargo publish`, because the
/// downstream's packaged tarball does not have the upstream crate's directory
/// layout. Centralising the macro invocation here keeps the path resolution
/// local to this crate, where the `migrations/` directory always ships
/// alongside.
#[cfg(feature = "db")]
#[macro_export]
macro_rules! cfg_db {
    ($($item:item)*) => {
        $($item)*
    };
}

#[cfg(not(feature = "db"))]
#[macro_export]
macro_rules! cfg_db {
    ($($item:item)*) => {};
}

/// Await a chaos injection point (statement position). See [`chaos`].
///
/// `#[allow(unused_macros)]`: every call site lives in a `#[cfg(feature =
/// "db")]` module (`queue`, `worker`, `scheduler`, ...). A no-`db` build
/// (e.g. `--no-default-features --features testing`) compiles the macro but
/// none of its invocations. CI's `-D warnings` would fail on that unused-macro
/// warning. Mirrors `chaos_fallible!`.
#[cfg(feature = "chaos")]
#[allow(unused_macros)]
macro_rules! chaos_point {
    ($name:ident) => {
        $crate::chaos::hit($crate::chaos::points::$name).await
    };
}

/// Await a chaos injection point (compiled out; const-checks the point name).
#[cfg(not(feature = "chaos"))]
#[allow(unused_macros)]
macro_rules! chaos_point {
    ($name:ident) => {{
        const _: $crate::chaos::points::ChaosPoint = $crate::chaos::points::$name;
    }};
}

/// Await a fallible chaos injection point at a `?` site; propagates an injected
/// error via `From` into the enclosing function's error type. See [`chaos`].
#[cfg(feature = "chaos")]
#[allow(unused_macros)]
macro_rules! chaos_fallible {
    ($name:ident) => {
        $crate::chaos::hit_fallible($crate::chaos::points::$name).await?
    };
}

/// Fallible chaos injection point (compiled out; const-checks the point name).
#[cfg(not(feature = "chaos"))]
#[allow(unused_macros)]
macro_rules! chaos_fallible {
    ($name:ident) => {{
        const _: $crate::chaos::points::ChaosPoint = $crate::chaos::points::$name;
    }};
}

/// Ask a `LISTEN`/`NOTIFY` send site whether its wake should be dropped
/// (expression position, evaluates to `bool`). Synchronous — no `.await`. See
/// [`chaos`].
#[cfg(feature = "chaos")]
#[allow(unused_macros)]
macro_rules! chaos_drop_notify {
    ($name:ident) => {
        $crate::chaos::should_drop_notify($crate::chaos::points::$name)
    };
}

/// Drop-notify query (compiled out; const-checks the point name, always
/// `false`). The `false` is a compile-time constant, so the guarded `NOTIFY`
/// branch is dead-code-eliminated in a non-chaos build — zero hot-path cost.
#[cfg(not(feature = "chaos"))]
#[allow(unused_macros)]
macro_rules! chaos_drop_notify {
    ($name:ident) => {{
        const _: $crate::chaos::points::ChaosPoint = $crate::chaos::points::$name;
        false
    }};
}

// Re-export the crate-internal chaos macros by path. Injection sites can then
// call `crate::chaos_point!(NAME)` regardless of module-declaration order. A
// plain `macro_rules!` is only visible by bare name to code textually after it.
// Each `use` resolves to whichever cfg arm compiled, so it is config-agnostic.
// Not `#[macro_export]`: these are test-harness internals, never public API.
#[allow(unused_imports)]
pub(crate) use {chaos_drop_notify, chaos_fallible, chaos_point};

#[cfg(feature = "db")]
pub const MIGRATIONS: diesel_migrations::EmbeddedMigrations =
    diesel_migrations::embed_migrations!();

// Consume the env var from build.rs. Cargo then recompiles this crate and
// re-runs embed_migrations!() whenever a migration is added or removed, even
// when no Rust source file changed.
#[cfg(feature = "db")]
const _MIGRATIONS_LIST: &str = env!("HARVEST_MIGRATIONS_LIST");

/// The complete set of Harvest migrations, concatenated in timestamp order,
/// as one SQL string ready to apply to a fresh Postgres.
///
/// This is the **paved path** for testcontainers-backed integration tests: use
/// it as the `with_init_sql` payload instead of hand-rolling a
/// `concat!(include_str!(...))` list of individual migrations. A hand-rolled
/// list silently drifts out of date whenever a new migration lands. For
/// example, `nd_block_tests` was missing
/// `20260704000001_harvest_build_policy_ramp`. Every workflow start there
/// failed `column "target_build_id" does not exist`. Nobody saw it, because
/// CI only *compiled* that suite, never *ran* it against a DB.
/// `full_migrations_sql()` can never drift: `build.rs` regenerates the bundle
/// from the `migrations/` directory on every build.
///
/// Intentionally unconditional (not `db`-feature-gated). It is a cheap
/// `&'static str` with no dependency on Diesel. So every test context reaches
/// it without feature juggling, including the plugin crate's integration tests
/// and no-default builds.
///
/// `#[doc(hidden)]`: this is a test-support helper, not part of the engine's
/// semver-stable public surface. It stays `pub` so the plugin crate's
/// integration tests can call it across the crate boundary.
#[doc(hidden)]
#[must_use]
pub const fn full_migrations_sql() -> &'static str {
    include_str!(concat!(env!("OUT_DIR"), "/all_migrations_bundle.sql"))
}

/// The migration bundle a testcontainers-backed suite should apply, honouring
/// the `HARVEST_TEST_PARTITIONED` layout switch (issue #958).
///
/// Identical to [`full_migrations_sql`] unless `HARVEST_TEST_PARTITIONED` is
/// set to something other than `0`/`false`/empty. Then the opt-in partitioned
/// layout is enabled on the fresh database as well.
///
/// **Why this exists.** Issue #958 requires that per-execution event semantics
/// be "byte-identical between layouts, asserted by running the existing
/// store/replay integration suites against both layouts". Every DB-backed suite
/// bootstraps through this one helper. One environment variable re-runs *any*
/// of them against the partitioned layout. There is no per-suite port, and no
/// separate set of assertions that could drift from the originals.
///
/// CI re-runs the subset listed with osclass `linuxpart` in
/// `.github/ci/integration-suites.txt`: the store, replay, history, retention,
/// legal-hold and end-to-end suites. That is a deliberate subset, not the whole
/// corpus. Every suite would double the Docker-backed CI time for suites that
/// never touch `harvest_events`. Adding one is a single manifest line.
///
/// The enable script is exactly the one
/// [`partition::enable_partitioning`](crate::partition::enable_partitioning)
/// executes, not a test-only reimplementation. So a suite passing here is
/// evidence about the layout operators actually get.
///
/// Returns `String` rather than `&'static str` because the payload now depends
/// on the environment. Callers that need bytes can use `.as_bytes()`.
///
/// `#[doc(hidden)]`: test-support, not semver-stable surface. Stays `pub` so
/// the plugin crate's integration tests can call it across the crate boundary.
#[doc(hidden)]
#[must_use]
pub fn test_init_sql() -> String {
    let mut sql = full_migrations_sql().to_string();
    if test_partitioned_layout_requested() {
        sql.push_str("\n\n");
        sql.push_str(&crate::partition::enable_sql(
            &crate::partition::EnableOptions::default(),
        ));
    }
    sql
}

/// Whether `HARVEST_TEST_PARTITIONED` asks for the partitioned layout.
///
/// Treats `0`, `false` and empty as off so a CI matrix can set the variable
/// unconditionally and vary only its value.
#[doc(hidden)]
#[must_use]
pub fn test_partitioned_layout_requested() -> bool {
    std::env::var("HARVEST_TEST_PARTITIONED").is_ok_and(|v| {
        let v = v.trim();
        !(v.is_empty() || v == "0" || v.eq_ignore_ascii_case("false"))
    })
}

/// Operator overrides for the defaults of an activity type.
pub mod activity_defaults;
/// Per-activity-type pause/resume for surgical outage containment (issue #807).
pub mod activity_pause;
/// Live progress from inside an activity (issue #2268).
pub mod activity_progress;
/// Adaptive concurrency limit per activity type (issue #1836).
pub mod adaptive_limit;
/// Admission gate primitive for incident-response operators (issue #377).
pub mod admission_gate;
/// AES-256-GCM payload codec and data-key providers (issue #1825).
pub mod aead_codec;
/// The operator policies of agent kinds (issue #2439).
pub mod agent_policy_log;
/// The rows of the durable agent stores.
pub mod agent_store;
/// History analyzer and linter.
pub mod analyzer;
/// Pure token-secret helpers shared by the mint route and the CLI (issue #942).
pub mod api_token;
/// The database guard on append-only `harvest_events` (issue #1817).
pub mod append_only;
/// R&D spike: physical backout, saga or a hybrid per workflow (issue #2012).
///
/// The `atomicity-spike` feature turns it on. The module has no stability
/// guarantee. See `docs/rnd/contention-adaptive-atomicity.md`.
#[cfg(feature = "atomicity-spike")]
#[doc(hidden)]
pub mod atomicity;
/// Audit trail for management API mutations (issue #158).
#[cfg(feature = "db")]
pub mod audit;
/// Keyed hash chain over exported audit rows (issue #1838).
pub mod audit_chain;
/// Audit-record export to an external sink for SIEM compliance (issue #953).
pub mod audit_export;
/// Open-awaitables diagnostic projection (issue #615).
pub mod awaitables;
/// Post-restore resumability verification for backup/PITR drills (issue #943).
pub mod backup_verify;
/// Batch operations for fleet-wide workflow cancel/terminate/signal (issue #102).
pub mod batch;
/// Batch workflow start types: caps and per-item request/result structs (issue #357).
pub mod batch_start;
/// Worker build-id routing for safe rolling deploys (issue #171).
///
/// The policy, ramp and compat rules build without `db`, so the SQLite
/// backend shares them.
pub mod build_routing;
pub mod builder;
pub mod cache;
/// Cached prepared statements for constant SQL text (issue #2651).
#[cfg(feature = "db")]
pub mod cached_stmt;
/// Calendar-aware schedule filtering: named exclusion sets, skip policies, and
/// schedule preview generation (issue #337).
pub mod calendar;
/// Built-in synthetic liveness canary (issue #796).
///
/// Reserved names + predicates for the throwaway workflow that probes the live
/// execution path. Distinct from the #512 replay canary.
pub mod canary;
/// Cancellation scopes and non-cancellable blocks (issue #1984).
pub mod cancellation_scope;
/// Deterministic chaos/fault-injection test harness (issue #940).
///
/// [`chaos::points`] is unconditional: a zero-cost const catalogue of named
/// injection points. The controller (`arm`, `hit`, `ChaosPlan`, ...) is
/// `#[cfg(feature = "chaos")]` and never part of a production binary.
#[doc(hidden)]
pub mod chaos;
/// Per-activity circuit breaker that stops dispatch during downstream
/// outages (issues #369, #1809).
pub mod circuit_breaker;
/// The rules of the durable codec key state, shared by each backend.
pub mod codec_key_state;
/// Payload-codec key rotation and the lazy re-encryption sweep (issue #948).
///
/// Home of **sanctioned in-place mutation exception #3** — see the module docs
/// and the "Engine invariants" section of `AGENTS.md`.
pub mod codec_rotation;
/// Durable completion callbacks (issue #605).
///
/// Pushes a workflow's terminal result to an operator-registered URL,
/// HMAC-signed and SSRF-guarded.
pub mod completion_callback;
pub mod completion_trigger;
/// Per-key concurrency limits for tenant fair-share scheduling (issue #247).
pub mod concurrency;
/// Cost-aware deferral of activities while a cost signal is high (autumn#1720).
pub mod cost_hold;
// Issue #1821 exempts this module. Each workflow poll runs under
// `catch_unwind`, so a panic here fails one workflow task, and replay builds a
// new context. Recovery from a poisoned lock can keep partial replay state.
/// Built-in SQL and HTTP steps for stored DAGs (issue #3246).
#[cfg(feature = "builtin-steps")]
pub mod builtin_steps;
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "a panic fails one workflow task and replay recovers it"
)]
pub mod context;
pub mod critical_path;
/// Cross-shard child workflow placement (issue #956).
///
/// The relay creates opt-in cross-shard children on their target shard. It
/// delivers their terminals back to the awaiting parent and applies the
/// parent-close cascade. Each step keeps shard-local ACID.
#[cfg(feature = "db")]
pub mod cross_shard_child;
pub mod dag;
pub mod dag_concurrency;
pub mod dag_crash;
/// Export format types for Directed Acyclic Graphs (DAGs) representing workflows.
pub mod dag_export;
#[cfg(feature = "stored-dags")]
pub mod dag_expr;
pub mod dag_leverage;
pub mod dag_linter;
#[cfg(any(test, feature = "testing"))]
pub mod dag_profiler;
pub mod dag_retry_envelope;
#[cfg(any(test, feature = "testing"))]
pub mod dag_simulator;
pub mod dag_slack;
pub mod dag_slot_schedule;
pub mod dag_template;
/// Debounced workflow starts — collapse trigger bursts into one run (issue #499).
pub mod debounce;
/// Time-travel replay debugger for recorded workflow histories (issue #949).
///
/// Read-only by construction: no new [`WorkflowEvent`](crate::event::WorkflowEvent)
/// variant, no migration, no engine-runtime change. Gated behind the `debugger`
/// feature (which enables `testing`).
#[cfg(feature = "debugger")]
pub mod debugger;
/// The fenced owner lease of each decision partition (issue #2251).
pub mod decision_owner;
/// Deterministic workflow guardrails: static source-level check for replay-breaking patterns.
pub mod det_check;
pub mod diagnostic;
/// Task dispatch channel seam (issue #1312): Postgres stays the source of
/// truth, a [`dispatch::TaskDispatch`] carries task references.
pub mod dispatch;
/// Deterministic simulation of the activity claim protocol (issue #1830),
/// and of the real worker loop (issue #2002).
pub mod dst;
/// Durable promises that any caller settles once (issue #1985).
pub mod durable_promise;
/// The rules of an activity that starts in the transaction of its decision.
pub mod eager_start;
/// Effective runtime-configuration introspection (issue #695).
///
/// [`effective_config::EffectiveConfigView`] is the serialisable, secret-free
/// snapshot served from `GET /api/harvest/admin/config`. The
/// [`effective_config::WorkerConfigView::from_worker_config`] mapping
/// destructures [`builder::WorkerConfig`] exhaustively (no `..`) so a new
/// tunable is a compile error until it is surfaced.
pub mod effective_config;
pub mod eligibility;
/// Keyed entity: serialized handlers over durable state for each key (issue #1975).
pub mod entity;
/// Read-only SQL over the state of one keyed entity (issue #2260).
#[cfg(feature = "owner-disk-cache")]
pub mod entity_sql;
/// The keyed-entity state projection (issue #2259).
pub mod entity_state;
/// Targeted PII erasure for completed workflow executions (issue #495).
///
/// Provides [`erase::erase_workflow_payloads`] (DB-gated) plus the pure
/// helpers [`erase::tombstone_payload_fields`] and
/// [`erase::is_terminal_state`] that are unit-testable without a database.
pub mod erase;
pub mod error;
pub mod event;
/// Event-batched workflow starts — fold many triggers into one batched run (issue #518).
pub mod event_batch;
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod execution;
pub mod executor;
/// The pending table of the external outbox and its trigger.
pub mod external_outbox;
/// Shard-placement-aware resolution for `workflow_id`-addressed external
/// signal/cancel targets (issue #1146).
#[cfg(feature = "db")]
pub mod external_target_location;
#[cfg(feature = "db")]
pub mod external_task;
pub mod failure;
/// Runtime weight overrides and state upkeep for fairness keys (issue #1976).
#[cfg(feature = "db")]
pub mod fairness_keys;
pub mod fan_out;
/// Non-destructive fork of a workflow run (issue #2000).
#[cfg(feature = "db")]
pub mod fork;
/// Pure fork helpers that read only an event history. Every backend shares
/// them.
pub mod fork_plan;
/// Keep a large child future off the stack of a debug build (issue #2752).
pub mod frame;
/// Replay fuzz harness (issue #1835). Not a stable API.
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
#[allow(
    clippy::expect_used,
    reason = "fuzz harness code: a failed `expect` is a finding"
)]
pub mod fuzzing;
/// One elected gauge sampler per shard and sampler kind.
pub mod gauge_election;
/// Group commit of one decision partition (issue #2256).
pub mod group_commit;
/// Deterministic workflow guardrail rule catalog (issue #173).
pub mod guardrail;
#[cfg(feature = "db")]
pub mod handle;
#[cfg(feature = "db")]
pub mod handle_typed;
/// Activity heartbeat flusher. The flush loop has no DB dependency. The
/// Postgres sink needs the `db` feature (issue #1800).
#[doc(hidden)]
pub mod heartbeat;
pub mod history_export;
/// History shape fingerprints — compare runs by event structure.
pub mod history_shape;
/// Hot code swap for workflow definitions via runtime modules (issue #967).
///
/// R&D spike. Hosts a `#[workflow]` body as a runtime-loaded WebAssembly
/// module registered under an explicit `BuildId`. The shipped build-routing
/// machinery then governs a swap, with no new safety machinery and no
/// replay-surface change. See `docs/rnd/hot-code-swap.md`.
#[cfg(feature = "hot-code-swap")]
pub mod hot_swap;
/// Postgres registry for hot-swappable workflow modules (issue #967).
#[cfg(feature = "hot-code-swap")]
pub mod hot_swap_store;
pub mod info;
/// Activity execution interceptors (issue #680): an ordered middleware chain
/// wrapping every activity execution on the worker (regular + local).
pub mod interceptor;
/// The Ledger census hook (issues #2366 and #2414). Never in a release build.
#[cfg(all(feature = "ledger-census", feature = "db"))]
pub mod ledger_census;
/// Keyed digests of the write ledger (issue #3070).
pub mod ledger_digest;
/// Every persisted workflow execution state and every sanctioned transition.
pub mod lifecycle;
/// LLM token and cost budgets per run and per tenant (issue #1997).
pub mod llm_budget;
/// Agent cost ledger: model, tokens, cost and latency per LLM step (issue
/// #1996).
pub mod llm_ledger;
/// `cfg(loom)` synchronization-primitive shim (std under normal builds).
///
/// Contained to the modules that opt into loom model checking; see
/// `docs/testing/loom.md`. Internal — not part of the public API.
mod loom_sync;
/// The MCP export hints of a `#[workflow(mcp)]` workflow (issue #3064).
pub mod mcp_hints;
/// `metrics` crate adapter for [`telemetry::MetricsRecorder`].
///
/// Bridges every `record_*` call to the global [`metrics`] registry. An
/// application on `metrics-exporter-prometheus` or another compatible backend
/// then gets harvest engine metrics with no extra glue code.
///
/// Enabled by the `metrics-rs` cargo feature.
#[cfg(feature = "metrics-rs")]
pub mod metrics_rs_adapter;
/// Migration applier for a dedicated Harvest database (issue #1240).
#[cfg(feature = "db")]
pub mod migrate;
/// Durable mutual-exclusion locks for workflow code (`ctx.mutex`, issue #691).
pub mod mutex;
/// Pure rules of the non-terminal replay-divergence block: the backoff and
/// the search-attrs diagnostic. Every backend shares them.
pub mod nd_block;
/// The log of agent profile overlays (issue #2371).
pub mod overlay_log;
/// The owner-local disk cache of decided histories (issue #2258).
#[cfg(feature = "owner-disk-cache")]
pub mod owner_disk_cache;
pub mod partition;
/// Export of aged event partitions to object storage (issue #2009).
pub mod partition_archive;
pub mod payload_codec;
/// The depth cap on payloads that Harvest keeps, shared by both backends (issues
/// #2224, #2225).
pub mod payload_depth;
/// Sweep of payload blobs that no execution references (issue #2123).
pub mod payload_orphans;
pub mod payload_store;
/// The connection transport a DSN's `sslmode` selects, with TLS through
/// rustls.
#[cfg(feature = "db")]
pub mod pg_tls;
pub mod poison_pill;
pub mod policy;
pub mod pool;
/// The post-quantum TLS crypto provider for every connection Harvest opens.
#[cfg(feature = "pq-tls")]
pub mod pq_tls;
pub mod prelude;
/// Types and definitions for querying workflow state and metadata.
pub mod query;
#[doc(hidden)] // internal implementation detail; no stability guarantee
pub mod queue_fairness;
pub mod queue_pause;
/// Per-tenant resource quotas on executions, history, and DLQ (issue #946).
///
/// Pure types ([`quota::QuotaPolicy`], [`quota::QuotaResource`],
/// [`quota::resolve_quota_key`], [`quota::check_quota`]) compile without the
/// `db` feature; [`quota::load_quota_usage`]/[`quota::list_quota_usage`] are
/// DB-gated.
pub mod quota;
#[cfg(feature = "db")]
mod quota_lock_order;
/// Registry-aware `quota_key` backfill for pre-upgrade executions (issue #1226).
///
/// Pure logic ([`quota_reconcile::resolve_backfill`],
/// [`quota_reconcile::ReconcileSummary`]) compiles without the `db` feature;
/// the sweep and its periodic spawner are DB-gated.
pub mod quota_reconcile;
/// Automatic resume of a shard rebalance stalled after its cutover (issue
/// #1839).
pub mod rebalance_resume;
/// Durable outbound calls to a remote MCP or A2A task (issue #2006).
pub mod remote_task;
#[cfg(feature = "stored-dags")]
pub mod stored_dag;
// The Postgres side of `remote_task`. A flat file keeps the core module tree
// flat (`sqlite_feasibility_docs`).
#[cfg(feature = "db")]
mod remote_task_db;
// The position index of the activity terminal scan (issue #2330).
mod activity_scan_index;
pub mod replay;
/// Stratified in-flight history sampling for the replay-drift gate (issue #798).
///
/// Carries the pure, database-free vocabulary of the sample bundle. The sample
/// export (`GET /admin/history/export-sample`), the
/// `harvest history export-sample` CLI bundle writer and
/// [`testing::ReplayVerifier::replay_bundle`] share it. So the bundle wire
/// shape cannot drift between producer and consumer.
pub mod replay_sample;
/// Cross-region DR fencing and replication-lag measurement (issue #954).
pub mod replication;
/// Pure rules of an operator rerun: the source gates and their texts. Every
/// backend shares them.
pub mod rerun_plan;
#[cfg(feature = "db")]
pub mod reset;
/// Pure planners of a workflow reset: the wire types and the boundary rules.
/// Every backend shares them.
pub mod reset_plan;
/// Resident workflow state between decisions (issue #1798).
///
/// Only the `testing` feature can create a [`resident::ResidentWorkflow`].
/// Other builds hide the module from the docs.
#[cfg_attr(not(feature = "testing"), doc(hidden))]
pub mod resident;
pub mod retention;
/// Per-activity-type retry budget that bounds retry load (issue #1793).
pub mod retry_budget;
/// Retry envelope analysis: which configured attempts fit the deadline.
pub mod retry_envelope;
/// Outage ride-through: the longest outage that one retrying call survives.
pub mod retry_ride_through;
/// Retry storm forecast: how much load an outage adds, and where it lands.
pub mod retry_storm;
/// Continue-as-new run-chain assembly (issue #701).
pub mod run_chain;
pub mod saga;
/// Background control-loop liveness heartbeats (issue #797).
pub mod scanner_health;
/// One active background scanner per shard, elected by a lease (issue #1795).
pub mod scanner_lease;
/// Workflow payload-schema contract baseline and replay-compatibility diffing (issue #794).
///
/// Deliberately ungated: the CLI links `autumn-harvest` with
/// `default-features = false`, so the gate must be reachable without `db` or
/// `schema`.
pub mod schema_contract;
/// Worker session fleet-side registry and pure decision functions (issue #606).
pub mod sessions;
/// Shape census: the usual and the rare paths over many runs.
pub mod shape_census;
pub mod shard;
/// A task-local fence on the shards one request may reach (issue #1803).
pub mod shard_fence;
/// Shard rebalancing: migrating quiescent workflow executions across shards
/// (issue #964).
pub mod shard_rebalance;
/// Backend-neutral shard rules: placement, schedules, fan-out and slot sets.
///
/// Ungated, so a backend without the `db` feature places a run as Postgres does.
pub mod shard_rules;
/// Shared, immutable JSON payload for the workflow start path (issue #1733).
pub mod shared_json;
// The signal stash of the matcher (issue #2349).
mod signal_stash;
/// Sends `BEGIN` in one round trip with the first reads of a transaction.
///
/// Engine internal with no stability guarantee. It is `pub` for the
/// integration tests only.
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod tx_pipeline;
/// Retry a transaction after a deadlock or serialization abort (issue #1822).
///
/// Engine internal with no stability guarantee. It is `pub` for the
/// integration tests only.
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod tx_retry;

/// The keys of the dynamic rate-limit buckets. Each backend builds them.
pub mod rate_bucket_key;
/// The pure pacing rules of a token bucket. Each backend applies them.
pub mod rate_pacing;
/// `cfg(shuttle)` async-primitive shim (tokio under normal builds).
///
/// Only the modules that opt into Shuttle model checking use it. See
/// `docs/testing/shuttle.md`. Internal, not part of the public API.
mod shuttle_sync;
/// Signal handler registry for push-based reactive signal handling (issue #546).
pub mod signal_handler;
/// `always!` and `sometimes!` for workflow code (issue #2033).
#[doc(hidden)]
pub mod sim_probe;
pub mod simulator;
/// Adaptive worker dispatch-slot tuner (issue #548).
pub mod slot_tuner;
/// Per-execution stall diagnosis — the root-cause classifier (issue #809).
pub mod stall_diagnosis;
/// Request-scoped idempotency keys for plain workflow starts (issue #808).
pub mod start_idempotency;
/// The child links that a purge keeps with the summary of a parent.
#[cfg(feature = "db")]
pub mod summary_child_links;
/// One physical table over two diesel `table!` declarations (issue #2492).
#[cfg(feature = "db")]
pub mod table_split;
/// OpenTelemetry integration: trace-context propagation and metrics.
pub mod telemetry;
/// Tenant keys: validation shared by tokens, starts and retention (issue #1977).
pub mod tenant;
#[cfg(any(test, feature = "testing"))]
pub mod test_generator;
/// Replay test harness for verifying workflow determinism pre-deploy.
#[cfg(any(test, feature = "testing"))]
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "test harness code, not a production path"
)]
pub mod testing;
/// Workflow-start throttle — pace admissions, defer the excess (issue #607).
pub mod throttle;
/// Forecast when each throttled start runs, from bursts or real schedules.
pub mod throttle_forecast;
/// Date and time helpers over jiff (ADR 0018).
pub mod time;
/// Per-execution timeline read model (issue #739).
pub mod timeline;
/// Backend-neutral workflow timeout rules: the chain cap of a start or a
/// child, and the deadline that fired.
///
/// Ungated, so a backend without the `db` feature resolves a chain cap as
/// Postgres does.
pub mod timeout_rules;
/// The rules of a stored TLS key exchange policy. Shared by both backends.
pub mod tls_policy_rules;
#[cfg(any(test, feature = "testing"))]
pub mod trace_export;
/// The triage patch and its merge rule (issue #759). Shared by both backends.
pub mod triage_patch;
pub mod types;
pub mod update;
/// Pre-deploy upgrade verdict for each in-flight run (issue #1995).
#[cfg(any(test, feature = "testing"))]
pub mod upgrade_check;
/// Read-only per-tenant/per-workflow usage aggregation (issue #596).
///
/// Pure wire-format types compile without the `db` feature;
/// [`usage::load_usage_grouped`] is DB-gated.
pub mod usage;
#[cfg(feature = "db")]
pub mod version_gate_retirement;
#[cfg(feature = "db")]
pub mod version_usage;
/// Inbound HTTP webhook trigger descriptors (issue #344).
///
/// Pure, unconditional (not `db`-gated) — the `#[webhook]` macro's
/// companion function must always compile. See the module docs for the
/// autumn-web-owns-verification design.
pub mod webhook_trigger;

#[cfg(feature = "db")]
#[doc(hidden)]
pub mod dlq;
/// The pure dead-letter model that both backends share.
pub mod dlq_model;
/// Automatic load shedding driven by backlog age (issue #1794).
pub mod load_shed;
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod models;
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod notify;
/// A background loop that its caller spawns or runs.
#[cfg(feature = "db")]
pub mod prepared_loop;
/// Progress chunks and durable stream rules that both backends share.
pub mod progress;
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod queue;
/// Metric-gated automatic abort of a build ramp (issue #1814).
pub mod ramp_guard;
/// Keep a by-id task row statement on the primary key.
#[doc(hidden)]
pub mod row_guard;
/// The rules of a run-default override. Shared by both backends.
pub mod run_default_rules;
/// Operator overrides for per-type `sla` and `execution_timeout` (issue #2387).
pub mod run_defaults;
#[cfg(feature = "sandbox-activities")]
pub mod sandbox;
#[cfg(feature = "db")]
pub mod schedule_decision;
/// Schedule herd forecast: which cron schedules fire at the same moment.
pub mod schedule_herd;
/// Operator overrides for code-declared schedules (issues #2385 and #2386).
#[cfg(feature = "db")]
pub mod schedule_override;
/// The partial update of a workflow schedule and its override rules
/// (issues #771, #2386 and #2390). Shared by both backends.
pub mod schedule_patch;
/// Backend-neutral cron and interval slot arithmetic (issue #2031).
pub mod schedule_plan;
#[cfg(feature = "db")]
pub mod scheduler;
#[cfg(feature = "db")]
#[allow(clippy::wildcard_imports)]
#[doc(hidden)]
pub mod schema;
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod signal;
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod store;
/// The rows of the board of an agent swarm (issue #2814).
pub mod swarm_board;
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod timeout;
#[cfg(feature = "wasm-activities")]
pub mod wasm_activities;
/// Journaled, capability-gated host calls for WASM activities (issue #2014).
#[cfg(feature = "wasm-activities")]
pub mod wasm_journal;
/// Ed25519 publisher signatures for WASM modules (issue #1838).
#[cfg(feature = "wasm-activities")]
pub mod wasm_signing;
/// Postgres storage and dispatch resolution for WASM activities (issue #965).
#[cfg(feature = "wasm-activities")]
pub mod wasm_store;
#[cfg(feature = "db")]
#[doc(hidden)]
pub mod worker;
/// Per-worker outlier (gray-failure) detection (issue #1815).
pub mod worker_outlier;
#[cfg(feature = "db")]
pub mod workers;
/// The operator override of a workflow retry policy (issue #2409).
pub mod workflow_retry;
/// The workflow table, and the workflow types of stored DAG names.
pub mod workflow_table;
/// The workflow task timeout rules that both backends share (issue #494).
pub mod workflow_task_timeout;
/// The write ledger record and its OCSF shape (issue #3071).
pub mod write_ledger;

pub use adaptive_limit::AdaptiveLimitConfig;
pub use admission_gate::{
    AdmissionGate, AdmissionGateCache, AdmissionGateId, AdmissionGateView, GateMode, GateScope,
    MAX_ACTIVE_GATES, ProducerContractEntry, ProducerGateStatus, StartProducer, check_admission,
    global_admission_gate_cache, producer_contract, set_global_admission_gate_cache,
};
pub use analyzer::{
    AnalyzerRule, AnalyzerWarning, ExcessiveRetriesRule, HistoryAnalyzer, LargePayloadRule,
    SuspiciousTimerRule,
};
pub use builder::{
    BuiltHarvest, HarvestBuilder, HarvestBuilderError, StickyRoutingConfig, WorkerConfig,
};
pub use cache::{CachedWorkflowState, WorkflowCache};
#[cfg(feature = "db")]
pub use calendar::{
    BackfillSlot, create_calendar, delete_calendar, get_calendar, list_calendars,
    load_exclusions_for_calendar, plan_backfill_with_calendar, preview_schedule_firings,
    replace_calendar_exclusions,
};
pub use calendar::{
    BusinessCalendars, BusinessDayRejection, BusinessDayResolution, Calendar, MAX_BUSINESS_DAYS,
    ScheduleFirePreview, add_business_days, add_business_days_bounded, apply_skip_policy,
    calendar_excludes_weekends, is_business_day, is_excluded_date, next_business_day_at_or_after,
    schedule_local_date,
};
pub use canary::{
    CANARY_ACTIVITY_NAME, CANARY_WORKFLOW_NAME_PREFIX, is_canary_workflow, is_reserved_canary_name,
};
pub use cancellation_scope::{CancellationScope, NonCancellable, ScopeRun};
pub use completion_trigger::{
    CompletionTrigger, ConditionGate, InputMapping, MAX_CONDITION_DEPTH, MAX_CONDITION_IN_VALUES,
    MAX_CONDITION_NODES, TerminalState, TriggerCondition, gate_stored_condition,
};
pub use context::{
    ActivityContext, ActivityExecutionInfo, ActivityIdentity, AutoHeartbeatGuard,
    DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION, DEFAULT_HISTORY_BLOAT_WARN_FRACTION,
    DEFAULT_HISTORY_BYTE_HARD_CAP, DEFAULT_HISTORY_CONTINUE_AS_NEW_THRESHOLD,
    DEFAULT_HISTORY_EVENT_HARD_CAP, DEFAULT_SESSION_ACQUISITION_TIMEOUT,
    DEFAULT_WORKFLOW_LOG_MAX_LINES, DEFAULT_WORKFLOW_LOG_MAX_MESSAGE_BYTES, LoserCancelReason,
    MutexGuard, MutexHandle, RaceBuilder, RaceWinner, Session, SessionOptions, TimerHandle,
    TimerOutcome, WorkflowCommand, WorkflowContext, WorkflowExecutionInfo, WorkflowHistoryPolicy,
    WorkflowLogLevel, WorkflowLogPolicy, WorkflowLogger, is_reserved_session_activity_name,
};
pub use critical_path::{CriticalPathAnalyzer, CriticalPathResult};
pub use dag::{
    DagBuildError, DagBuilder, DagCondition, DagDefinition, DagDispatchDecision, DagInputBinding,
    DagMapTaskRef, DagMergeSource, DagSignalGate, DagTask, DagTaskRef, GateTimeoutAction,
};
pub use dag_concurrency::{
    ConcurrencyProfile, Schedule as DagSchedule, Segment as ConcurrencySegment,
};
pub use dag_crash::{CrashOption, CrashPlan, CrashStep, DagCrashPlanner};
#[cfg(feature = "testing")]
pub use dag_export::export_profile_mermaid_gantt;
pub use dag_export::{export_dot, export_mermaid, export_mermaid_with_critical_path};
pub use dag_leverage::{DagLeverage, TaskLeverage};
pub use dag_linter::{
    DagLinter, DagRule, DagWarning, DuplicateNodeNameRule, ExcessiveParallelismRule,
    MissingRetryPolicyRule, MissingTimeoutRule,
};
#[cfg(any(test, feature = "testing"))]
pub use dag_profiler::{DagProfile, DagProfiler, ProfilerEvent, ProfilerEventKind};
#[cfg(any(test, feature = "testing"))]
pub use dag_simulator::{DagSimulator, DagSimulatorResult};
pub use dag_slack::{DagSlackAnalyzer, DagSlackReport, TaskSlack};
pub use dag_slot_schedule::{DagSlotScheduler, SlotPlacement, SlotSchedule};
pub use det_check::{
    DetCheckReport, DetFinding, DetLocation, DetSeverity, DetSuppression, check_dir, check_file,
    check_paths, check_source,
};
pub use diagnostic::{DiagnosticReport, SimulatorResultExt};
pub use error::{CapabilityMissPhase, HarvestError, HarvestResult, TimeoutType};
pub use event::{SideEffectKind, WorkflowEvent};
#[cfg(feature = "db")]
pub use execution::{
    CancelledWorkflowExecution, IdempotentStartOutcome, ORIGIN_BACKFILL, ORIGIN_MANUAL_TRIGGER,
    ORIGIN_SCHEDULED, PausedWorkflowExecution, RETRY_CHAIN_MAX_DEPTH, RETRY_CHAIN_MAX_REDRIVES,
    ResolvedRun, ResumedWorkflowExecution, ScheduleRunQuery, ScheduleRunRow, ScheduleRunStateCount,
    SignalWithStartOutcome, SignalWithStartParams, StartWorkflowParams, StartedWorkflowExecution,
    UpdateWithStartOutcome, UpdateWithStartParams, WorkflowCountDimension, WorkflowCountQuery,
    WorkflowCountRow, WorkflowTypeNonTerminalCount, annotate_workflow_execution,
    auto_resume_expired_pauses, cancel_live_attempt, cancel_workflow_execution,
    count_workflow_executions_grouped, list_schedule_runs, non_terminal_counts_by_workflow_name,
    pause_live_attempt, pause_workflow_execution, redrive_target,
    resolve_execution_id_by_workflow_id, resolve_live_attempt, resolve_live_attempt_id,
    resume_live_attempt, resume_workflow_execution, schedule_run_state_summary,
    select_resolved_run, signal_with_start_workflow_execution,
    signal_with_start_workflow_execution_with_metrics,
    signal_with_start_workflow_execution_with_metrics_and_codecs, start_or_load_workflow_execution,
    start_or_load_workflow_execution_idempotent,
    start_or_load_workflow_execution_idempotent_with_codecs,
    start_or_load_workflow_execution_with_codecs, start_or_load_workflow_execution_with_metrics,
    start_or_load_workflow_execution_with_metrics_and_codecs, terminate_live_attempt,
    terminate_workflow_execution, update_with_start_workflow_execution,
    update_with_start_workflow_execution_with_metrics,
    update_with_start_workflow_execution_with_metrics_and_codecs,
};
pub use executor::{WorkflowOutcome, run_workflow};
pub use guardrail::{
    GuardrailFinding, GuardrailSuppression, GuardrailSuppressionError, RuleCategory, RuleEntry,
    Severity, catalog as guardrail_catalog, rule_by_id as guardrail_rule_by_id,
};
#[cfg(feature = "db")]
pub use handle::{
    StartedWorkflowHandle, TransactionalStartOptions, TransactionalStartOutcome, WorkflowHandle,
    WorkflowHandleClient, WorkflowResult, WorkflowResultState,
    start_or_load_workflow_execution_with_handle,
};
#[cfg(feature = "db")]
pub use handle_typed::{
    TypedSignalWithStartOptions, TypedStartOptions, TypedUpdateWithStartOptions,
    TypedWorkflowHandle, TypedWorkflowResult,
};
pub use history_export::{
    DEFAULT_HISTORY_EXPORT_MAX_BYTES, HISTORY_EXPORT_SCHEMA, HISTORY_EXPORT_VERSION,
    HistoryExportDocument, HistoryExportError, HistoryExportRequest, HistoryExportSizeLimit,
    HistoryExportStatus, HistoryPayloadPolicy, export_history, export_mermaid_sequence,
};
pub use info::{
    ActivityHandlerFn, ActivityInfo, DagInfo, InterfaceHandlerRecord, QueryHandlerFn,
    QueryHandlerInfo, SideEffectInfo, SignalHandlerInfo, UpdateHandlerFn, UpdateHandlerInfo,
    UpdateValidatorFn, WorkflowHandlerFn, WorkflowInfo, WorkflowInterfaceRecord,
};
pub use interceptor::{
    ActivityInterceptor, ActivityInterceptorFuture, ActivityInterceptorNext, ActivityInvocation,
};
pub use mcp_hints::{McpHints, McpReversibility};
pub use mutex::{
    DEFAULT_MUTEX_LEASE_TTL, MutexGrantOutcome, MutexWakeTarget, effective_mutex_lease_ttl,
    set_mutex_lease_ttl,
};
pub use payload_codec::{
    CodecError, IdentityCodec, LossyDecodeOutcome, PayloadCodec, PayloadCodecs,
    UNDECODABLE_MARKER_KEY, UNDECODABLE_REASON_CODEC_ERROR, UNDECODABLE_REASON_INVALID_BASE64,
    UNDECODABLE_REASON_INVALID_JSON, UNDECODABLE_REASON_UNKNOWN_CODEC, undecodable_marker,
};
pub use payload_store::{
    OffloadedRef, PayloadOffloader, PayloadStore, PayloadStoreError, PayloadStoreFuture,
};
pub use policy::validate_schedule;
pub use policy::{
    AdaptiveLimitPolicy, CatchupPolicy, JitterPolicy, MapFailurePolicy, OverlapPolicy,
    RetryBudgetPolicy, RetryPolicy, Schedule, SkipPolicy, TaskStatus, TriggerRule,
    WorkflowSchedule,
};
pub use pool::{HarvestPoolConfig, compute_pool_sizes};
pub use query::QueryRegistry;
pub use replay::{
    CONTINUE_AS_NEW_SIDE_EFFECT_NAME, ChildOrTimerMatch, ContinueAsNewMatch,
    DEADLINE_PROBE_SIDE_EFFECT_NAME, HistoryMatch, HistoryMatcher, MutexGrantMatch,
    PatchMarkerMatch, SagaMarkerMatch, SideEffectNowMatch, SignalOrTimerMatch, TimerFireMatch,
};
#[cfg(feature = "db")]
pub use reset::{
    BatchResetItem, BatchResetOutcome, ResetInvalidPoint, ResetPlan, ResetPoint, ResetResult,
    ResetSignalReapplyPolicy, ResetSkipReason, ResetUnresolvedSideEffect, WorkflowResetError,
    WorkflowResetRequest, batch_skip_reason, preview_workflow_reset, reset_workflow_execution,
    resolve_batch_reset_one, resolve_reset_point, validate_reset_point,
};
pub use retention::{
    ArchiveFetchError, ArchiveFetchFuture, ArchiverFuture, HistoryArchiver, LegalHoldOutcome,
    RetentionConfig, legal_hold_active,
};
#[cfg(feature = "db")]
pub use retention::{
    RetentionHooks, RetentionMonitor, RetentionRuntime, RetentionStatus, RetentionTickResult,
    release_legal_hold, set_legal_hold,
};
pub use retry_budget::RetryBudgetConfig;
pub use run_chain::{
    RunChainRecord, RunChainResponse, RunChainRow, assemble_run_chain, outcome_for_state,
};
pub use saga::Saga;
#[cfg(feature = "db")]
pub use schedule_decision::record_decision_graceful;
#[cfg(feature = "db")]
pub use scheduler::{
    DagCatalog, RegisteredDag, SchedulerMonitor, SchedulerRuntime, compile_dag_catalog,
    register_schedules, register_workflow_schedules, register_workflow_schedules_with_codecs,
    tick_once, trigger_unified_dag,
};
pub use schema_contract::{
    AcknowledgedBreakingChange, ActivitySchemaEntry, ChangeKind, CompatibilityRules,
    DEFAULT_SCHEMA_CONTRACT_PATH, MAX_DELTAS, SCHEMA_CONTRACT_VERSION, SchemaContractDiff,
    SchemaContractError, SchemaCoverage, SchemaDelta, SchemaRole, SchemaSubject,
    SideEffectSchemaEntry, Verdict, WorkflowSchemaContract, WorkflowSchemaEntry,
    canonicalize_schema, diff_schema_contracts, dropped_acknowledgements, subject_label,
    unacknowledged_breaking,
};
#[cfg(feature = "db")]
pub use shard::ShardedDbPool;
pub use shard::{ShardPlacement, ShardPlacementError, ShardRouter, ShardRouterParts};
pub use shared_json::SharedJson;
pub use signal_handler::SignalHandlerRegistry;
pub use simulator::{SimulatorResult, WorkflowSimulator};
pub use stall_diagnosis::{
    AwaitedSignalFacts, BlockedOn, BlockingCircuitPhase, DiagnosisInputs, ExecutionHealth,
    ExternalHandoffFacts, NdBlockFacts, PendingActivityFacts, PendingChildFacts, PendingTimerFacts,
    ReplayWaitFacts, TIMER_OVERDUE_GRACE_SECONDS, WorkflowTaskFacts, activity_precedence,
    classify_execution, classify_pending_activity, classify_workflow_task, summarize,
    workflow_task_hard_impediment, workflow_wake_was_missed,
};
#[cfg(feature = "db")]
pub use store::AwaitMode;
pub use telemetry::{
    ActivityStatus, MetricsRecorder, NoOpMetrics, NoOpPropagator, ResidentOutcome,
    SCANNER_SHARD_LABEL_NONE, TelemetryConfig, TelemetryConfigBuilder, TraceContextCarrier,
    TraceContextPropagator, USER_METRIC_PREFIX, UserMetricError, UserMetrics, WebhookOutcome,
    WorkflowStatus, validate_user_metric,
};
#[cfg(any(test, feature = "testing"))]
pub use test_generator::TestHarnessGenerator;
#[cfg(feature = "testing")]
pub use testing::{
    BatchReplayReport, CiReport, FailOnMode, FixtureResult, FixtureStatus, HarnessErrorKind,
    ReplayBlocked, ReplayDrift, ReplayDriftReport, ReplayVerifier, ReportFormat, TestRunOutcome,
    TestRunStatus, WorkflowTestEnv, WorkflowTestRun,
};
#[cfg(any(test, feature = "testing"))]
pub use testing::{
    CanaryFailureDetail, CanaryTypeSummary, CanaryVerdict, ReplayCanaryOptions, ReplayCanaryReport,
};
#[cfg(any(test, feature = "testing"))]
pub use testing::{
    HistorySnapshot, NonDeterminismKind, ReplayReport, ReplayStatus, WorkflowReplayer,
};
pub use timeline::{
    SlowestStep, StepKind, StepOutcome, Timeline, TimelineEventRow, TimelineRollup, TimelineStep,
    derive_timeline,
};
#[cfg(any(test, feature = "testing"))]
pub use trace_export::export_chrome_trace;
pub use triage_patch::{TriageFieldChange, TriageOutcome, TriagePatch};
pub use types::{
    ActivityExecId, BuildId, DeploymentName, ExecutionId, ExternalActivityToken, ExternalAwaitId,
    ExternalCancelId, ExternalSignalId, ExternalTarget, ParentClosePolicy, Priority, SessionId,
    ShardId, StartProvenance, StartSource, TimerId, UpdateId, WorkerId, WorkflowId,
    WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
};
pub use update::UpdateRegistry;
#[cfg(feature = "db")]
pub use version_usage::{
    VersionExecutionStateGroup, VersionUsageFilters, VersionUsageShardRow, load_version_usage,
};
pub use webhook_trigger::{
    WebhookCtx, WebhookHandlerError, WebhookHandlerFn, WebhookTarget, WebhookTriggerInfo,
    validate_webhook_triggers,
};

#[cfg(feature = "hot-code-swap")]
pub use hot_swap::{
    DECIDE_ABI_VERSION, DECIDE_FUEL, DECIDE_MAX_WALL_CLOCK, DECIDE_MEMORY_BYTES,
    DECIDE_RUN_FUEL_BUDGET, DECIDE_RUN_WALL_CLOCK_BACKSTOP, DecideOutcome, DecideRequest,
    DecideResponse, DecisionCache, HotSwapError, LoadedWorkflowModule, MAX_CACHED_DECISION_BYTES,
    MAX_CACHED_DECISIONS, MAX_CACHED_RESPONSE_BYTES, MAX_DECIDE_REQUEST_BYTES, MAX_DECIDE_STEPS,
    MAX_GUEST_TEXT_BYTES, MAX_QUEUE_NAME_BYTES, MAX_WORKFLOW_MODULE_BYTES, MIN_SIGNING_KEY_BYTES,
    ModuleDescriptor, ModuleHost, ModuleRegistry, ModuleVerification, PreparedBinding,
    clamp_decide_limits, compute_module_hash, default_decide_limits, encode_decide_request,
    is_module_hosted, module_workflow_handler, sign_module_binding, verify_module_bytes,
    with_module_host,
};
#[cfg(feature = "hot-code-swap")]
pub use hot_swap_store::{
    WorkflowModuleRow, fetch_workflow_module, list_workflow_modules,
    list_workflow_modules_for_build, publish_workflow_module, retire_build_modules,
    sync_build_into_registry,
};

#[cfg(feature = "wasm-activities")]
pub use wasm_activities::{
    DEFAULT_FUEL, DEFAULT_MAX_WALL_CLOCK, DEFAULT_MEMORY_BYTES, EPOCH_TICK_INTERVAL,
    WASM_MAX_OUTPUT_BYTES, WasmCapabilities, WasmLimits, WasmModuleStore, deadline_ticks,
    invoke_wasm_activity,
};
#[cfg(feature = "wasm-activities")]
pub use wasm_store::{
    MAX_WASM_MODULE_BYTES, PreparedWasmActivity, WasmActivityRegistration, WasmBinding,
    WasmDispatch, WasmModuleRow, fetch_wasm_module_bytes, list_wasm_modules,
    publish_signed_wasm_module, publish_wasm_module, resolve_active_wasm_hash,
    resolve_active_wasm_module, resolve_active_wasm_version, resolve_wasm_dispatch,
    seed_registered_wasm_modules, seed_signed_wasm_module, seed_wasm_module,
};

#[cfg(feature = "db")]
pub use store::EventHistory;

#[cfg(feature = "db")]
pub use models::{AuditRecord, NewAuditRecord};

#[cfg(feature = "db")]
pub use diesel;
#[cfg(feature = "db")]
pub use diesel_async;

pub use dlq_model::parse_instant;

#[cfg(feature = "db")]
pub use queue::{ConcurrencyKeyStats, QueueScalingSignal, QueueTaskCounts, queue_task_counts};

// Allow macro-generated code to use ::autumn_harvest::serde_json
pub use serde_json;
// Allow macro-generated code to use ::autumn_harvest::serde
pub use serde;
// Allow macro-generated code to use ::autumn_harvest::jiff
pub use jiff;
// Diesel wrapper types for jiff, for crates that query Harvest tables.
#[cfg(feature = "db")]
pub use jiff_diesel;
// Allow macro-generated code to use ::autumn_harvest::uuid (e.g. update_with_start UUIDv5 derivation)
pub use uuid;
// Allow macro-generated code to use ::autumn_harvest::futures.
#[doc(hidden)]
pub use futures;

/// Parse a human-readable byte-size string like `"2MiB"`, `"256KiB"`, `"4MB"`.
///
/// Accepted suffixes: `KiB`, `KB`, `MiB`, `MB`, `GiB`, `GB`, or no suffix for
/// plain bytes. Returns `None` for empty strings or unrecognised suffixes.
///
/// ## Examples
///
/// ```rust
/// assert_eq!(autumn_harvest::parse_byte_size("2MiB"), Some(2 * 1024 * 1024));
/// assert_eq!(autumn_harvest::parse_byte_size("256KiB"), Some(256 * 1024));
/// assert_eq!(autumn_harvest::parse_byte_size("4MB"), Some(4_000_000));
/// assert_eq!(autumn_harvest::parse_byte_size("invalid"), None);
/// ```
///
/// This body is a sibling of `autumn_harvest_macros::parse_byte_size_macro`
/// (issue #2625). Change both copies the same way. `cargo xtask audit
/// byte-size-parse-sync` checks that in CI.
#[must_use]
#[allow(clippy::option_if_let_else)]
pub fn parse_byte_size(s: &str) -> Option<u64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    // Try suffixes in longest-first order to avoid prefix collisions.
    let (digits, multiplier): (&str, u64) = if let Some(n) = s.strip_suffix("GiB") {
        (n.trim(), 1024 * 1024 * 1024)
    } else if let Some(n) = s.strip_suffix("GB") {
        (n.trim(), 1_000_000_000)
    } else if let Some(n) = s.strip_suffix("MiB") {
        (n.trim(), 1024 * 1024)
    } else if let Some(n) = s.strip_suffix("MB") {
        (n.trim(), 1_000_000)
    } else if let Some(n) = s.strip_suffix("KiB") {
        (n.trim(), 1024)
    } else if let Some(n) = s.strip_suffix("KB") {
        (n.trim(), 1_000)
    } else {
        (s, 1)
    };
    let n: u64 = digits.parse().ok()?;
    n.checked_mul(multiplier)
}

/// Parse a human-readable duration string like `"5m"`, `"30s"`, `"1h"`.
///
/// Used by macro-generated code — not intended for direct use.
#[doc(hidden)]
#[must_use]
pub fn task_duration(s: &str) -> Option<std::time::Duration> {
    let mut total_secs = 0u64;
    let mut current_num = String::new();

    for ch in s.chars() {
        if ch.is_ascii_digit() {
            if current_num == "0" {
                current_num.clear();
            }
            if current_num.len() > 20 {
                return None;
            }
            current_num.push(ch);
        } else if ch.is_ascii_alphabetic() {
            let num: u64 = current_num.parse().ok()?;
            current_num.clear();
            match ch {
                's' => total_secs = total_secs.checked_add(num)?,
                'm' => total_secs = total_secs.checked_add(num.checked_mul(60)?)?,
                'h' => total_secs = total_secs.checked_add(num.checked_mul(3600)?)?,
                'd' => total_secs = total_secs.checked_add(num.checked_mul(86400)?)?,
                _ => return None,
            }
        } else if ch != ' ' {
            return None;
        }
    }

    if !current_num.is_empty() || total_secs == 0 {
        return None;
    }

    Some(std::time::Duration::from_secs(total_secs))
}

/// Every source file of the `worker` module, joined in file-name order
/// (issue #2833).
///
/// Some source guards read the worker as one text. They count the callers of
/// a function, or the reads of a loader. The split into files must not narrow
/// what they scan, so they read this text. It lives here, not in `worker`,
/// because those guards also run without the `db` feature.
#[cfg(test)]
pub(crate) fn worker_source() -> String {
    module_source("worker")
}

/// Every source file under `src/<module>`, joined in path order (issue #2850).
///
/// The walk includes each subdirectory, so a guard over a nested module such
/// as `context` scans each of its files.
#[cfg(test)]
pub(crate) fn module_source(module: &str) -> String {
    fn collect(dir: &std::path::Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read a module directory") {
            let path = entry.expect("read a module directory entry").path();
            if path.is_dir() {
                collect(&path, files);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                files.push(path);
            }
        }
    }
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join(module);
    let mut files = Vec::new();
    collect(&dir, &mut files);
    files.sort();
    files
        .iter()
        .map(|path| std::fs::read_to_string(path).expect("read a module source file"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::task_duration;
    use std::time::Duration;

    #[cfg(feature = "db")]
    #[test]
    fn embedded_migrations_include_one_harvest_initial() {
        use diesel::migration::MigrationSource;
        use diesel::pg::Pg;

        let migrations =
            <diesel_migrations::EmbeddedMigrations as MigrationSource<Pg>>::migrations(
                &super::MIGRATIONS,
            )
            .expect("embedded migrations should load");
        let harvest_initial_count = migrations
            .iter()
            .filter(|migration| migration.name().to_string().ends_with("_harvest_initial"))
            .count();

        assert_eq!(harvest_initial_count, 1);
    }

    #[test]
    fn task_duration_parses_compound_values() {
        assert_eq!(task_duration("1h 30m"), Some(Duration::from_mins(90)));
        assert_eq!(task_duration("5s"), Some(Duration::from_secs(5)));
        assert_eq!(task_duration("2d"), Some(Duration::from_hours(48)));
    }

    #[test]
    fn task_duration_rejects_invalid_values() {
        assert_eq!(task_duration(""), None);
        assert_eq!(task_duration("5"), None);
        assert_eq!(task_duration("5x"), None);
    }

    #[test]
    fn task_duration_rejects_overflow() {
        assert_eq!(task_duration("18446744073709551615d"), None); // u64::MAX
        assert_eq!(task_duration("18446744073709551615h"), None); // u64::MAX
        assert_eq!(task_duration("18446744073709551615m"), None); // u64::MAX
        assert_eq!(task_duration("18446744073709551614s 2s"), None); // Add overflow
    }

    #[test]
    fn havoc_task_duration_oom_prevention() {
        // Attack: Provide an excessively long string of digits.
        // The implementation rejects it early instead of boundedly growing `current_num`.
        let massive_input = "1".repeat(100);
        let result = task_duration(&massive_input);
        assert_eq!(result, None);
    }

    #[test]
    fn task_duration_allows_zero_padded_values() {
        let zero_padded = format!("{}1s", "0".repeat(50));
        assert_eq!(task_duration(&zero_padded), Some(Duration::from_secs(1)));
        // 0s is rejected globally by task_duration, so we test None
        assert_eq!(task_duration("000000000000s"), None);
        assert_eq!(task_duration("0000010m"), Some(Duration::from_secs(600)));
    }
}
