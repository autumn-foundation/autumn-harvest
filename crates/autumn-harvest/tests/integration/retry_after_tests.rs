//! Activity-driven next-retry delay — honor downstream `Retry-After` (issue #744).
//!
//! `ActivityFailure::with_retry_after(Duration)` lets an activity author hand the
//! engine a downstream-supplied delay hint (e.g. an HTTP `Retry-After` header).
//! The NEXT retry attempt is then scheduled at `now + hint` instead of the
//! `RetryPolicy`-computed backoff, for that one attempt only.
//!
//! `ActivityFailure`/`resolve_retry_after_hint` themselves are pure and already
//! covered by exhaustive unit tests in `src/failure.rs` and `src/policy.rs`
//! (including the 100-randomized-hints success-metric property test). This file
//! covers the two things those unit tests cannot:
//!
//! - **AC6 (replay determinism)** — a history produced by a retry_after-delayed
//!   retry contains nothing a replay could observe differently. See
//!   `replay_tests`, which needs only the `testing` feature and no DB.
//! - **AC2 / AC3 / AC4 / AC5 / the success metric** — the hint reaches the real
//!   `harvest_task_queue.scheduled_at` column end-to-end through a live worker.
//!   See `db_tests`, which needs the `db` feature and Postgres.
//! - **Local activities** (`#[activity(local = true)]`) — PR #1140 found that
//!   `run_local_activity_inline`'s retry-sleep read only
//!   `run.retry_policy.next_delay(attempt)`. It ignored `retry_after` and the
//!   ceiling. Local activities retry INLINE in the workflow task, never through
//!   `harvest_task_queue`. So this path is separate from the remote retry loop
//!   that `next_retry_delay` governs. `local_retry_after_end_to_end_test`
//!   (`db_tests`) covers it, with pure unit tests on `worker::local_retry_delay`.
//!
//! If `worker.rs`'s `next_retry_delay`/`handle_activity_result` stops consulting
//! `ActivityFailure::retry_after` / `resolve_retry_after_hint`, every test in
//! `db_tests` fails at RUNTIME. The observed `scheduled_at` then reflects the
//! unmodified `RetryPolicy` delay, not the hint.

// ---------------------------------------------------------------------------
// AC6 — replay determinism: a retry_after-influenced history replays unchanged.
// ---------------------------------------------------------------------------
//
// `retry_after` never appears in `harvest_events`. A non-terminal retry
// attempt leaves NO event; only the task row's `scheduled_at`/`error` columns
// change. The terminal `ActivityFailed`/`ActivityCompleted` event carries no
// `retry_after` field. So a history from a retry_after-delayed retry is
// byte-identical to one without, and replays identically. This test locks
// that invariant in.
#[cfg(feature = "testing")]
mod replay_tests {
    use std::future::Future;
    use std::pin::Pin;

    use autumn_harvest::context::WorkflowContext;
    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{HistorySnapshot, ReplayStatus, WorkflowReplayer};
    use autumn_harvest::types::{ActivityExecId, ExecutionId};
    use jiff::Timestamp;
    use serde_json::Value;

    fn failing_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.execute_activity_raw("call_api", Value::Null, "default")
                .await
                .map_err(|e| e.to_string())?;
            unreachable!("the recorded history always ends in a terminal ActivityFailed")
        })
    }

    /// A two-attempt run produces a history whose terminal
    /// `ActivityFailed.attempt == 2`. Its one retry is delayed by a
    /// `retry_after` hint, not the policy's own backoff. The non-terminal
    /// attempt-1 failure leaves no event. Only the transient task row's
    /// `scheduled_at`/`error` columns change. So no `retry_after`-specific
    /// event exists to replay differently.
    ///
    /// This snapshot is deliberately SIMPLIFIED. A real run also appends an
    /// `ActivityStarted` event on EVERY claim attempt
    /// (`worker::append_activity_started_if_pending`). A real two-attempt
    /// history carries two `ActivityStarted` events that this snapshot omits.
    /// The omission does not weaken the test.
    /// `HistoryMatcher::scan_activity_terminal`'s forward scan tolerates any
    /// number (including zero) of `ActivityStarted` events for a matching
    /// `activity_id` before the terminal event. So a snapshot with only the
    /// events replay depends on still exercises the real matcher path. Replay
    /// must succeed whatever wall-clock delay (or `ActivityStarted` count)
    /// produced this sequence.
    #[tokio::test]
    async fn retry_after_delayed_retry_history_replays_unchanged() {
        let exec_id = ExecutionId::new();
        let act_id = ActivityExecId::new();

        let events = vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id: act_id,
                name: "call_api".into(),
                input: Value::Null,
                queue: "default".into(),
                result_cap: None,
            },
            // The one and only recorded terminal event -- no trace of the
            // retry_after hint that governed the attempt-1 -> attempt-2 delay.
            WorkflowEvent::ActivityFailed {
                activity_id: act_id,
                error: "rate limited".into(),
                attempt: 2,
                error_type: "Http429".into(),
                non_retryable: false,
                details: None,
            },
        ];

        let snapshot = HistorySnapshot {
            workflow_name: "retry_after_wf".into(),
            execution_id: exec_id,
            events,
            context_headers: None,
            execution_timeout: None,
            deadline_at: None,
            start_provenance: None,
            parent_execution_id: None,
            workflow_id: None,
            queue_name: None,
        };

        let report = WorkflowReplayer::new()
            .register_fn("retry_after_wf", failing_workflow)
            .replay_from_snapshot(snapshot)
            .await;

        assert!(
            matches!(report.status, ReplayStatus::WorkflowFailed { .. }),
            "a retry_after-delayed-retry history must replay to the same \
             WorkflowFailed outcome a plain policy-driven retry would produce, \
             with no divergence: {report:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// AC2 / AC3 / AC4 / AC5 / success metric — end-to-end DB integration tests.
// ---------------------------------------------------------------------------
#[cfg(feature = "db")]
mod db_tests {
    use std::any::TypeId;
    use std::collections::HashMap;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::failure::{ActivityFailure, IntoActivityErrorString};
    use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
    use autumn_harvest::models::{NewWorkflowExecution, TaskQueueItem, WorkflowExecution};
    use autumn_harvest::queue::{self, EnqueueParams, TaskType};
    use autumn_harvest::schema::{harvest_task_queue, harvest_workflow_executions};
    use autumn_harvest::telemetry::TelemetryConfig;
    use autumn_harvest::types::ExecutionId;
    use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
    use autumn_harvest::{JitterPolicy, RetryPolicy, WorkflowContext, store};

    use diesel::prelude::*;
    use diesel_async::pooled_connection::AsyncDieselConnectionManager;
    use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
    use jiff::Timestamp;
    use testcontainers::ContainerAsync;
    use testcontainers::ImageExt;
    use testcontainers_modules::postgres::Postgres;
    use testcontainers_modules::testcontainers::runners::AsyncRunner;
    use uuid::Uuid;

    // -----------------------------------------------------------------------
    // DB setup — env-var-redirectable, otherwise testcontainers.
    // -----------------------------------------------------------------------

    fn init_sql() -> Vec<u8> {
        autumn_harvest::test_init_sql().as_bytes().to_vec()
    }

    async fn setup_db() -> (String, Option<ContainerAsync<Postgres>>) {
        if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
            return (url, None);
        }
        let container = Postgres::default()
            .with_init_sql(init_sql())
            .with_tag("16")
            .start()
            .await
            .expect("failed to start Postgres container");
        let host = container.get_host().await.expect("host");
        let port = container.get_host_port_ipv4(5432).await.expect("port");
        let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
        (url, Some(container))
    }

    fn build_pool(url: &str) -> DbPool {
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
        deadpool::managed::Pool::builder(manager)
            .max_size(8)
            .build()
            .expect("pool build failed")
    }

    async fn connect(url: &str) -> AsyncPgConnection {
        <AsyncPgConnection as AsyncConnection>::establish(url)
            .await
            .expect("failed to connect to Postgres")
    }

    // -----------------------------------------------------------------------
    // Handlers.
    // -----------------------------------------------------------------------

    type BoxFut<'a> =
        Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>>;

    /// Workflow: schedule one activity named "echo" via the plain raw path (no
    /// per-call overrides) onto the workflow's own queue, then suspend on it.
    fn wf_one_activity(ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
        Box::pin(async move {
            let queue = ctx.queue_name().to_string();
            ctx.execute_activity_raw("echo", input, &queue)
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// Always fails with a fast (2s) `retry_after` hint; the registered
    /// `RetryPolicy` would compute a 999s delay. Proves the hint OVERRIDES the
    /// policy delay (AC2). It grants no extra attempts: the policy's
    /// `max_attempts` cap is untouched.
    fn fail_retry_after_2s(
        _ctx: &autumn_harvest::ActivityContext,
        _input: serde_json::Value,
    ) -> BoxFut<'_> {
        Box::pin(async move {
            Err(ActivityFailure::retryable("Http429", "rate limited")
                .with_retry_after(Duration::from_secs(2))
                .into_error_payload())
        })
    }

    /// Always fails with a `retry_after` hint (999s) far over a LOW configured
    /// ceiling -- proves the hint is CLAMPED to the ceiling, never rejected
    /// (AC3).
    fn fail_retry_after_over_ceiling(
        _ctx: &autumn_harvest::ActivityContext,
        _input: serde_json::Value,
    ) -> BoxFut<'_> {
        Box::pin(async move {
            Err(ActivityFailure::retryable("Http429", "rate limited")
                .with_retry_after(Duration::from_secs(999))
                .into_error_payload())
        })
    }

    /// Always fails with `retry_after = Duration::ZERO` -- proves a zero hint
    /// falls through to the normal policy-computed delay rather than retrying
    /// immediately (AC3).
    fn fail_retry_after_zero(
        _ctx: &autumn_harvest::ActivityContext,
        _input: serde_json::Value,
    ) -> BoxFut<'_> {
        Box::pin(async move {
            Err(ActivityFailure::retryable("Http429", "rate limited")
                .with_retry_after(Duration::ZERO)
                .into_error_payload())
        })
    }

    /// Fails NON-retryably with a (fast) `retry_after` hint present. Proves
    /// `non_retryable` wins (AC4). The task goes straight to terminal failure
    /// and is never requeued, whatever the hint.
    fn fail_non_retryable_with_retry_after(
        _ctx: &autumn_harvest::ActivityContext,
        _input: serde_json::Value,
    ) -> BoxFut<'_> {
        Box::pin(async move {
            Err(ActivityFailure::non_retryable("Fatal", "boom")
                .with_retry_after(Duration::from_millis(1))
                .into_error_payload())
        })
    }

    /// Always fails with a LARGE (5s) `retry_after` hint; the registered
    /// `RetryPolicy` delay is small (50ms). Proves the interaction with
    /// `schedule_to_close` (AC5). The hint alone crosses a tight
    /// `schedule_to_close` deadline that the policy's small delay does not.
    fn fail_retry_after_5s(
        _ctx: &autumn_harvest::ActivityContext,
        _input: serde_json::Value,
    ) -> BoxFut<'_> {
        Box::pin(async move {
            Err(ActivityFailure::retryable("Http429", "rate limited")
                .with_retry_after(Duration::from_secs(5))
                .into_error_payload())
        })
    }

    /// Workflow: schedule a LOCAL activity (retries run INLINE in the workflow
    /// task, never through `harvest_task_queue`) with an explicit retry policy
    /// passed at the call site.
    fn wf_one_local_activity(ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
        Box::pin(async move {
            ctx.execute_local_activity_raw(
                "local_echo",
                input,
                Some(
                    RetryPolicy::fixed(2, Duration::from_secs(999)).with_jitter(JitterPolicy::None),
                ),
                None,
            )
            .await
            .map_err(|e| e.to_string())
        })
    }

    /// Local activity that records `Instant::now()` on every attempt.
    ///
    /// It uses shared state, since `ActivityHandlerFn` is a plain fn pointer
    /// with no closure capture. Attempt 1 fails with a fast (1.5s)
    /// `retry_after` hint against a 999s registered policy delay. Attempt 2
    /// succeeds. If the hint is ignored (the bug this test catches), the gap
    /// between the two timestamps is ~999s, not ~1.5s.
    fn local_retry_after_2s(
        ctx: &autumn_harvest::ActivityContext,
        _input: serde_json::Value,
    ) -> BoxFut<'_> {
        Box::pin(async move {
            let stamps = Arc::clone(
                ctx.state::<Arc<std::sync::Mutex<Vec<std::time::Instant>>>>()
                    .expect("attempt-timestamp state should be registered"),
            );
            stamps
                .lock()
                .expect("timestamp lock poisoned")
                .push(std::time::Instant::now());
            if ctx.attempt() == 1 {
                return Err(ActivityFailure::retryable("Http429", "rate limited")
                    .with_retry_after(Duration::from_millis(1500))
                    .into_error_payload());
            }
            Ok(serde_json::json!("ok"))
        })
    }

    // -----------------------------------------------------------------------
    // Registry / worker construction.
    // -----------------------------------------------------------------------

    fn wf_info(
        name: &'static str,
        handler: autumn_harvest::info::WorkflowHandlerFn,
    ) -> WorkflowInfo {
        WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name,
            module: "retry_after_tests",
            handler,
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

    fn act_info(
        name: &'static str,
        handler: autumn_harvest::info::ActivityHandlerFn,
        retry: Option<RetryPolicy>,
        default_schedule_to_close: Option<Duration>,
    ) -> ActivityInfo {
        ActivityInfo {
            name,
            module: "retry_after_tests",
            default_retry_policy: retry,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close,
            default_queue: Some("default"),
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
            handler,
            input_schema: None,
            output_schema: None,
        }
    }

    /// Build a registry with the given activity registration and an optional
    /// `retry_after_ceiling` override (defaults to the builder-level constant
    /// when `None`).
    fn build_registry(
        workflows: Vec<WorkflowInfo>,
        activities: Vec<ActivityInfo>,
        retry_after_ceiling: Option<Duration>,
    ) -> Arc<HandlerRegistry> {
        build_registry_with_state(
            workflows,
            activities,
            retry_after_ceiling,
            autumn_harvest::context::empty_shared_state(),
        )
    }

    /// Same as [`build_registry`] but with caller-supplied typed shared state
    /// (used by the local-activity test to inject an `Arc<Mutex<Vec<Instant>>>`
    /// the handler records attempt timestamps into).
    fn build_registry_with_state(
        workflows: Vec<WorkflowInfo>,
        activities: Vec<ActivityInfo>,
        retry_after_ceiling: Option<Duration>,
        state: autumn_harvest::context::SharedState,
    ) -> Arc<HandlerRegistry> {
        let telemetry = Arc::new(TelemetryConfig::default());
        let mut registry =
            HandlerRegistry::with_state_and_telemetry(workflows, activities, state, telemetry);
        if let Some(ceiling) = retry_after_ceiling {
            registry = registry.with_retry_after_ceiling(ceiling);
        }
        Arc::new(registry)
    }

    /// `ActivityInfo` for a local (`is_local: true`) activity.
    ///
    /// Local activities have no `harvest_task_queue` row, so `default_queue` is
    /// irrelevant. The call site (`ctx.execute_local_activity_raw`) supplies the
    /// retry policy, so it is `None` here.
    fn local_act_info(
        name: &'static str,
        handler: autumn_harvest::info::ActivityHandlerFn,
    ) -> ActivityInfo {
        ActivityInfo {
            name,
            module: "retry_after_tests",
            default_retry_policy: None,
            default_start_to_close: Some(Duration::from_secs(20)),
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
            is_local: true,
            max_input_bytes: None,
            max_result_bytes: None,
            requires: None,
            handler,
            input_schema: None,
            output_schema: None,
        }
    }

    fn build_worker(worker_id: &str, queue: &str, registry: Arc<HandlerRegistry>) -> Arc<Worker> {
        Arc::new(
            Worker::new(
                WorkerRuntimeConfig {
                    gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
                    codec_rotation_batch_size: 0,
                    scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
                    dr: autumn_harvest::replication::DrConfig::default(),
                    worker_id: worker_id.to_string(),
                    queues: vec![queue.to_string()],
                    notification_database_url: None,
                    max_concurrent_workflows: 1,
                    max_concurrent_activities: 1,
                    max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
                    claim_slots_per_shard: None,
                    claim_batch_max: None,
                    claim_lean: true,
                    eager_activity_start: true,
                    poll_interval: Duration::from_millis(25),
                    shutdown_timeout: Duration::from_secs(1),
                    cancellation_grace_period: Duration::from_secs(1),
                    sticky_timeout: Duration::from_secs(5),
                    max_local_activity_start_to_close: Duration::from_secs(60),
                    shard_assignments: vec![autumn_harvest::types::ShardId::new(0)],
                    worker_heartbeat_interval: Duration::from_secs(5),
                    build_id: String::new(),
                    deployment_name: None,
                    workflow_cache_size: 1000,
                    workflow_cache_bytes: autumn_harvest::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
                    resident_workflows: true,
                    priority_aging_secs: None,
                    unknown_target_grace_window: Duration::from_secs(5),
                    poison_pill_threshold: 3,
                    capability_miss_max_redeliveries: 5,
                    workflow_task_timeout: Duration::from_secs(10),
                    workflow_panic_max_attempts: 3,
                    labels: HashMap::new(),
                    queue_weights: HashMap::new(),
                    max_workflow_pause_duration: Duration::from_hours(24),
                    max_workflow_history_events: None,
                    shard_notification_database_urls: Vec::new(),
                    sharded_pool: None,
                    slot_tuner: None,
                    max_concurrent_sessions: 0,
                    fairness_keys: false,
                },
                registry,
            )
            .expect("worker should build"),
        )
    }

    // -----------------------------------------------------------------------
    // Seeding + read helpers.
    // -----------------------------------------------------------------------

    async fn seed_workflow(
        conn: &mut AsyncPgConnection,
        workflow_name: &'static str,
        input: serde_json::Value,
        queue: &str,
    ) -> ExecutionId {
        let exec_id = ExecutionId::new_for_shard(autumn_harvest::types::ShardId::new(0));
        let row = NewWorkflowExecution {
            quota_key: None,
            id: exec_id.as_uuid(),
            workflow_name,
            workflow_id: &format!("wf-{}", exec_id.as_uuid()),
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: input.clone().into(),
            parent_id: None,
            queue_name: queue,
            execution_timeout: None,
            deadline_at: None,
            chain_execution_timeout: None,
            chain_deadline_at: None,
            memo: None,
            search_attrs: None,
            assigned_build_id: None,
            parent_close_policy: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,
            sla: None,
            sla_deadline_at: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            retry_of_exec_id: None,
            origin: None,
            completion_callbacks: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        };
        diesel::insert_into(harvest_workflow_executions::table)
            .values(&row)
            .execute(conn)
            .await
            .expect("insert workflow execution");

        store::append_events(
            conn,
            exec_id,
            &[WorkflowEvent::WorkflowStarted {
                input: input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            }],
            0,
        )
        .await
        .expect("append WorkflowStarted");

        let mut params = EnqueueParams::new(queue, TaskType::Workflow, input);
        params.workflow_exec_id = Some(exec_id.as_uuid());
        params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(5);
        queue::enqueue(conn, &params)
            .await
            .expect("enqueue workflow task");

        exec_id
    }

    async fn load_execution(url: &str, exec_id: ExecutionId) -> WorkflowExecution {
        let mut conn = connect(url).await;
        harvest_workflow_executions::table
            .find(exec_id.as_uuid())
            .select(WorkflowExecution::as_select())
            .first(&mut conn)
            .await
            .expect("reload workflow execution")
    }

    async fn load_history(url: &str, exec_id: ExecutionId) -> Vec<WorkflowEvent> {
        let mut conn = connect(url).await;
        store::load_history(&mut conn, exec_id)
            .await
            .expect("load_history")
            .events
    }

    /// Load the single enqueued *activity* task row for `activity_name`.
    async fn load_activity_task(
        url: &str,
        exec_id: ExecutionId,
        activity_name: &str,
    ) -> TaskQueueItem {
        let mut conn = connect(url).await;
        let rows: Vec<TaskQueueItem> = harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
            .filter(harvest_task_queue::activity_name.eq(Some(activity_name.to_string())))
            .select(TaskQueueItem::as_select())
            .load(&mut conn)
            .await
            .expect("reload task rows");
        assert_eq!(
            rows.len(),
            1,
            "expected exactly one enqueued activity task for '{activity_name}'"
        );
        rows.into_iter().next().unwrap()
    }

    async fn wait_for_state(
        url: &str,
        exec_id: ExecutionId,
        want: &str,
        timeout: Duration,
    ) -> WorkflowExecution {
        tokio::time::timeout(timeout, async {
            loop {
                let e = load_execution(url, exec_id).await;
                if e.state == want {
                    break e;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("execution did not reach state {want} within {timeout:?}"))
    }

    /// Drive a worker until `exec_id` reaches `want`, then shut it down cleanly.
    async fn run_to_state(
        url: &str,
        pool: &DbPool,
        worker: Arc<Worker>,
        exec_id: ExecutionId,
        want: &str,
        timeout: Duration,
    ) -> WorkflowExecution {
        let runner = Arc::clone(&worker);
        let pool_for_run = pool.clone();
        let handle = tokio::spawn(async move { runner.run(&pool_for_run).await });
        let execution = wait_for_state(url, exec_id, want, timeout).await;
        worker.shutdown();
        handle.await.expect("worker task joins cleanly");
        execution
    }

    // -------------------------------------------------------------------
    // AC2 -- retry_after overrides the policy's computed delay for that
    // attempt only; the policy's attempt-cap is unaffected.
    // -------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retry_after_overrides_policy_delay_without_granting_extra_attempts() {
        let (url, _container) = setup_db().await;
        let queue = "q744-override";
        let mut conn = connect(&url).await;
        let exec_id =
            seed_workflow(&mut conn, "wf_one_activity", serde_json::json!({}), queue).await;
        let t_before = Timestamp::now();

        // Policy delay would be 999s; max_attempts = 2, so exactly one retry
        // (attempt 1 -> attempt 2) happens before the terminal failure.
        let registry = build_registry(
            vec![wf_info("wf_one_activity", wf_one_activity)],
            vec![act_info(
                "echo",
                fail_retry_after_2s,
                Some(
                    RetryPolicy::fixed(2, Duration::from_secs(999)).with_jitter(JitterPolicy::None),
                ),
                None,
            )],
            None,
        );
        let worker = build_worker("w744-override", queue, Arc::clone(&registry));
        let pool = build_pool(&url);

        let execution = run_to_state(
            &url,
            &pool,
            worker,
            exec_id,
            "FAILED",
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(
            execution.state, "FAILED",
            "the policy's max_attempts=2 cap must still terminate the run \
             (retry_after must not grant unlimited retries)"
        );

        let task = load_activity_task(&url, exec_id, "echo").await;
        assert_eq!(
            task.attempt, 2,
            "exactly max_attempts (2) attempts must have been made -- \
             retry_after must not change the attempt-cap decision"
        );
        assert_eq!(task.state, "FAILED");

        // The ONE requeue (after attempt 1 fails) sets scheduled_at to about
        // t_before + 2s (the retry_after hint), not t_before + 999s (policy).
        let observed_delay = task.scheduled_at - t_before;
        assert!(
            observed_delay > jiff::SignedDuration::from_millis(500)
                && observed_delay < jiff::SignedDuration::from_secs(30),
            "expected the retry_after hint (~2s) to govern the retry delay, \
             not the policy's 999s backoff; observed delay = {observed_delay:?}"
        );

        let history = load_history(&url, exec_id).await;
        assert!(
            history.iter().any(|e| matches!(
                e,
                WorkflowEvent::ActivityFailed { error, .. } if error == "rate limited"
            )),
            "the terminal ActivityFailed must carry the human-readable message, \
             not the wire envelope; history: {history:?}"
        );
    }

    // -------------------------------------------------------------------
    // AC3 -- an over-ceiling retry_after hint is clamped, never rejected.
    // -------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retry_after_over_ceiling_is_clamped_not_rejected() {
        let (url, _container) = setup_db().await;
        let queue = "q744-clamp";
        let mut conn = connect(&url).await;
        let exec_id =
            seed_workflow(&mut conn, "wf_one_activity", serde_json::json!({}), queue).await;
        let t_before = Timestamp::now();

        // A 1s ceiling; the hint (999s) must be clamped down to ~1s.
        let registry = build_registry(
            vec![wf_info("wf_one_activity", wf_one_activity)],
            vec![act_info(
                "echo",
                fail_retry_after_over_ceiling,
                Some(
                    RetryPolicy::fixed(2, Duration::from_secs(999)).with_jitter(JitterPolicy::None),
                ),
                None,
            )],
            Some(Duration::from_secs(1)),
        );
        let worker = build_worker("w744-clamp", queue, Arc::clone(&registry));
        let pool = build_pool(&url);

        run_to_state(
            &url,
            &pool,
            worker,
            exec_id,
            "FAILED",
            Duration::from_secs(20),
        )
        .await;

        let task = load_activity_task(&url, exec_id, "echo").await;
        let observed_delay = task.scheduled_at - t_before;
        assert!(
            observed_delay > jiff::SignedDuration::from_millis(200)
                && observed_delay < jiff::SignedDuration::from_secs(30),
            "a 999s hint against a 1s ceiling must clamp to ~1s, never the raw \
             999s hint and never rejected outright; observed delay = {observed_delay:?}"
        );
    }

    // -------------------------------------------------------------------
    // AC3 -- retry_after <= 0 falls through to the normal policy delay.
    // -------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn zero_retry_after_falls_through_to_policy_delay() {
        let (url, _container) = setup_db().await;
        let queue = "q744-zero-hint";
        let mut conn = connect(&url).await;
        let exec_id =
            seed_workflow(&mut conn, "wf_one_activity", serde_json::json!({}), queue).await;
        let t_before = Timestamp::now();

        // Policy delay is 2s; retry_after is ZERO, so the policy's 2s delay
        // must be honored instead of an immediate/zero-delay retry.
        let registry = build_registry(
            vec![wf_info("wf_one_activity", wf_one_activity)],
            vec![act_info(
                "echo",
                fail_retry_after_zero,
                Some(RetryPolicy::fixed(2, Duration::from_secs(2)).with_jitter(JitterPolicy::None)),
                None,
            )],
            None,
        );
        let worker = build_worker("w744-zero-hint", queue, Arc::clone(&registry));
        let pool = build_pool(&url);

        run_to_state(
            &url,
            &pool,
            worker,
            exec_id,
            "FAILED",
            Duration::from_secs(20),
        )
        .await;

        let task = load_activity_task(&url, exec_id, "echo").await;
        let observed_delay = task.scheduled_at - t_before;
        assert!(
            observed_delay > jiff::SignedDuration::from_millis(500)
                && observed_delay < jiff::SignedDuration::from_secs(30),
            "a zero retry_after hint must fall through to the policy's own 2s \
             delay, not retry immediately; observed delay = {observed_delay:?}"
        );
    }

    // -------------------------------------------------------------------
    // AC4 -- non_retryable wins over retry_after: immediate terminal failure.
    // -------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_retryable_wins_over_retry_after() {
        let (url, _container) = setup_db().await;
        let queue = "q744-non-retryable";
        let mut conn = connect(&url).await;
        let exec_id =
            seed_workflow(&mut conn, "wf_one_activity", serde_json::json!({}), queue).await;

        // Plenty of attempts remain (5) and the hint is fast (1ms) -- if
        // non_retryable were ignored we would see several fast retries.
        let registry = build_registry(
            vec![wf_info("wf_one_activity", wf_one_activity)],
            vec![act_info(
                "echo",
                fail_non_retryable_with_retry_after,
                Some(RetryPolicy::fixed(5, Duration::from_secs(1))),
                None,
            )],
            None,
        );
        let worker = build_worker("w744-non-retryable", queue, Arc::clone(&registry));
        let pool = build_pool(&url);

        run_to_state(
            &url,
            &pool,
            worker,
            exec_id,
            "FAILED",
            Duration::from_secs(20),
        )
        .await;

        let task = load_activity_task(&url, exec_id, "echo").await;
        assert_eq!(
            task.attempt, 1,
            "non_retryable must route straight to terminal failure on the \
             FIRST attempt -- no retry, regardless of the retry_after hint"
        );
        assert_eq!(task.state, "FAILED");

        let history = load_history(&url, exec_id).await;
        assert!(
            history.iter().any(|e| matches!(
                e,
                WorkflowEvent::ActivityFailed { non_retryable: true, error_type, .. }
                    if error_type == "Fatal"
            )),
            "history must record the non-retryable terminal failure; history: {history:?}"
        );
    }

    // -------------------------------------------------------------------
    // AC5 -- retry_after crossing schedule_to_close fires the existing
    // deadline-exceeded path instead of requeuing.
    // -------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retry_after_crossing_schedule_to_close_deadline_fires_timeout_not_requeue() {
        let (url, _container) = setup_db().await;
        let queue = "q744-stc-interaction";
        let mut conn = connect(&url).await;
        let exec_id =
            seed_workflow(&mut conn, "wf_one_activity", serde_json::json!({}), queue).await;

        // schedule_to_close = 2s, set once at the FIRST schedule (~test
        // start) and never refreshed on retry. `fail_retry_after_5s` returns
        // retry_after = 5s on every attempt, including the first one. So the
        // deadline check fires on attempt 1's failure, not after accumulated
        // retries. `handle_activity_result` calls
        // `schedule_to_close_deadline_exceeded(task, delay)` right after EVERY
        // failed attempt. `worker.rs` has no "wait until near-exhaustion"
        // special case. `now_at_attempt_1_failure + 5s` always exceeds
        // `enqueue_time + 2s` by at least 3 seconds, because
        // `now_at_attempt_1_failure >= enqueue_time`. No wall-clock race exists,
        // however slow the runner.
        //
        // Without the retry_after fix, `next_retry_delay` uses the 50ms/attempt
        // policy delay, which never crosses 2s across all 5 attempts. The run
        // then exhausts its 5 retries and reaches a plain retry-exhaustion
        // `ActivityFailed`. History has NO `ActivityTimedOut { ScheduleToClose }`.
        // That is the RED/GREEN discriminator this test locks in, not a timing
        // margin.
        let registry = build_registry(
            vec![wf_info("wf_one_activity", wf_one_activity)],
            vec![act_info(
                "echo",
                fail_retry_after_5s,
                Some(RetryPolicy::fixed(5, Duration::from_millis(50))),
                Some(Duration::from_secs(2)),
            )],
            None,
        );
        let worker = build_worker("w744-stc-interaction", queue, Arc::clone(&registry));
        let pool = build_pool(&url);

        run_to_state(
            &url,
            &pool,
            worker,
            exec_id,
            "FAILED",
            Duration::from_secs(20),
        )
        .await;

        let history = load_history(&url, exec_id).await;
        assert!(
            history.iter().any(|e| matches!(
                e,
                WorkflowEvent::ActivityTimedOut {
                    timeout_type: autumn_harvest::TimeoutType::ScheduleToClose,
                    ..
                }
            )),
            "a retry_after hint that would cross schedule_to_close must fire \
             ActivityTimedOut {{ ScheduleToClose }}; history: {history:?}"
        );
        assert!(
            !history
                .iter()
                .any(|e| matches!(e, WorkflowEvent::ActivityFailed { .. })),
            "no plain ActivityFailed should appear -- the deadline check must \
             short-circuit the requeue, not race it; history: {history:?}"
        );
    }

    // -------------------------------------------------------------------
    // PR #1140: local activities (`local = true`) must honor `retry_after`
    // too. Local-activity retries run INLINE in the workflow task via
    // `run_local_activity_inline`. That path is separate from the
    // remote/task-queue `next_retry_delay` that the tests above cover. Before
    // this fix it read only `run.retry_policy.next_delay(attempt)`. It ignored
    // both the hint and the configured ceiling.
    // -------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_retry_after_end_to_end_test() {
        let (url, _container) = setup_db().await;
        let queue = "q744-local-retry-after";
        let mut conn = connect(&url).await;
        let exec_id = seed_workflow(
            &mut conn,
            "wf_one_local_activity",
            serde_json::json!({}),
            queue,
        )
        .await;

        let stamps: Arc<Mutex<Vec<std::time::Instant>>> = Arc::new(Mutex::new(Vec::new()));
        let mut state_map = HashMap::new();
        state_map.insert(
            TypeId::of::<Arc<Mutex<Vec<std::time::Instant>>>>(),
            Box::new(Arc::clone(&stamps)) as Box<dyn std::any::Any + Send + Sync>,
        );

        let registry = build_registry_with_state(
            vec![wf_info("wf_one_local_activity", wf_one_local_activity)],
            vec![local_act_info("local_echo", local_retry_after_2s)],
            None,
            Arc::new(state_map),
        );
        let worker = build_worker("w744-local-retry-after", queue, Arc::clone(&registry));
        let pool = build_pool(&url);

        let execution = run_to_state(
            &url,
            &pool,
            worker,
            exec_id,
            "COMPLETED",
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(execution.state, "COMPLETED");

        let recorded = stamps.lock().expect("timestamp lock poisoned").clone();
        assert_eq!(
            recorded.len(),
            2,
            "expected exactly two attempts (fail once, succeed on retry); recorded: {recorded:?}"
        );
        let observed_delay = recorded[1].duration_since(recorded[0]);
        assert!(
            observed_delay > Duration::from_millis(500) && observed_delay < Duration::from_secs(30),
            "expected the retry_after hint (~1.5s) to govern the local-activity \
             retry delay, not the registered policy's 999s backoff; observed \
             delay = {observed_delay:?}"
        );
    }
}
