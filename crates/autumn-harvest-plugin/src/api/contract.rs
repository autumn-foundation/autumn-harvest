//! The route, request-field and response-field tables of the API contract.

/// Canonical `(METHOD, path-template)` list for every route in `harvest_api_router`.
///
/// The contract regression test compares this list against `docs/api-contract.json`;
/// update both together whenever routes change.
#[must_use]
#[allow(clippy::too_many_lines)]
pub const fn management_api_routes() -> &'static [(&'static str, &'static str)] {
    &[
        // ── workflows ────────────────────────────────────────────────────────
        ("GET", "/workflows"),
        ("GET", "/workflows/count"),
        ("GET", "/workflows/summaries"),
        ("GET", "/workflows/registered"),
        ("GET", "/workflows/registered/{name}/schema"),
        ("GET", "/workflows/registered/{name}/interface"),
        ("GET", "/workflows/{id}"),
        ("GET", "/workflows/{id}/history"),
        ("GET", "/workflows/{id}/result"),
        ("GET", "/workflows/{id}/history/export"),
        ("GET", "/workflows/{id}/archived-history"),
        ("GET", "/workflows/{id}/children"),
        ("GET", "/workflows/{id}/tree"),
        ("GET", "/workflows/{id}/stack"),
        ("GET", "/workflows/{id}/timeline"),
        // Durable per-execution author log lines. Admin-gated, read-only. See
        // docs/api-contract.json.
        ("GET", "/workflows/{id}/logs"),
        ("GET", "/workflows/{id}/awaitables"),
        // Per-execution stall diagnosis: admin-gated, read-only. See docs/api-contract.json.
        ("GET", "/workflows/{id}/diagnose"),
        ("GET", "/workflows/{id}/run-chain"),
        // Single-execution replay diagnosis: admin-gated, read-only POST (post_for_body_only). See
        // docs/api-contract.json.
        ("POST", "/workflows/{id}/replay-diagnosis"),
        // Ephemeral workflow progress SSE stream. Read-only, text/event-stream; NOT admin-gated.
        // See docs/api-contract.json.
        ("GET", "/workflows/{id}/stream"),
        // Durable output stream: text/event-stream, NOT admin-gated.
        ("GET", "/workflows/{id}/stream/durable"),
        ("POST", "/workflows/{workflow_name}/start"),
        ("POST", "/workflows/{workflow_name}/signal-with-start"),
        ("POST", "/workflows/{workflow_name}/update-with-start"),
        ("POST", "/workflows/{id}/cancel"),
        ("POST", "/workflows/{id}/terminate"),
        ("POST", "/workflows/{id}/rerun"),
        ("POST", "/workflows/{id}/pause"),
        ("POST", "/workflows/{id}/resume"),
        ("PATCH", "/workflows/{id}/triage"),
        ("POST", "/workflows/{id}/erase-payloads"),
        ("POST", "/workflows/{id}/legal-hold"),
        ("POST", "/workflows/{id}/legal-hold/release"),
        (
            "POST",
            "/workflows/{id}/activities/{activity_exec_id}/retry-now",
        ),
        (
            "POST",
            "/workflows/{id}/activities/{activity_exec_id}/fail-now",
        ),
        ("GET", "/workflows/{id}/completion-deliveries"),
        (
            "POST",
            "/workflows/{id}/completion-deliveries/{delivery_id}/redrive",
        ),
        ("POST", "/workflows/{id}/reset"),
        ("POST", "/workflows/{id}/fork"),
        ("POST", "/workflows/{id}/signal/{signal_name}"),
        // The agent answer routes (issue #2972). Each kind is a literal segment.
        (
            "POST",
            "/workflows/{id}/agent-answers/approval/{signal_name}",
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/authorization/{signal_name}",
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/demotion/{signal_name}",
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/reconcile/{signal_name}",
        ),
        ("POST", "/workflows/{id}/agent-answers/undo/{signal_name}"),
        ("POST", "/workflows/{id}/agent-compensation"),
        ("GET", "/workflows/{id}/queries"),
        ("GET", "/workflows/{id}/query/{query_name}"),
        ("POST", "/workflows/{id}/query/{query_name}"),
        ("POST", "/workflows/{id}/update/{update_name}"),
        ("GET", "/workflows/{id}/update/{update_id}/result"),
        // Workflow-type handler enumeration (read).
        ("GET", "/workflows/types/{workflow_name}/handlers"),
        // ── business-id ("latest run") variants ──────────────────
        // Missing-workflow_id guard: always 400. GET and POST share one handler.
        ("GET", "/workflows/by-id/{workflow_name}"),
        ("POST", "/workflows/by-id/{workflow_name}"),
        ("GET", "/workflows/by-id/{workflow_name}/{workflow_id}"),
        // Empty-workflow_id guard: literal trailing-slash form of the base route above; always 400.
        ("GET", "/workflows/by-id/{workflow_name}/"),
        (
            "GET",
            "/workflows/by-id/{workflow_name}/{workflow_id}/result",
        ),
        (
            "GET",
            "/workflows/by-id/{workflow_name}/{workflow_id}/stack",
        ),
        (
            "GET",
            "/workflows/by-id/{workflow_name}/{workflow_id}/children",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}",
        ),
        (
            "GET",
            "/workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/cancel",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/pause",
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/resume",
        ),
        // ── DAGs ─────────────────────────────────────────────────────────────
        ("GET", "/dags"),
        ("GET", "/dags/{dag_name}/runs"),
        ("GET", "/dags/{dag_name}/runs/{run_exec_id}"),
        ("POST", "/dags/{dag_name}/runs/{run_exec_id}/retry"),
        ("POST", "/dags/{dag_name}/trigger"),
        ("PATCH", "/dags/{dag_name}"),
        // ── dead-letter queue ─────────────────────────────────────────────────
        ("GET", "/dead-letters"),
        ("GET", "/dead-letters/aggregate"),
        ("POST", "/dead-letters/replay"),
        ("POST", "/dead-letters/discard"),
        ("POST", "/dead-letters/{id}/replay"),
        ("POST", "/dlq/redrive"),
        // ── external activity handoff ────────────────────────────
        ("POST", "/activities/external/{token}/complete"),
        ("POST", "/activities/external/{token}/fail"),
        ("POST", "/activities/external/{token}/heartbeat"),
        // ── workers ────────────────────────────────
        ("GET", "/workers"),
        ("GET", "/workers/{worker_id}"),
        ("GET", "/workers/health"),
        ("GET", "/workers/drain-preview"),
        ("POST", "/workers/{worker_id}/drain"),
        ("GET", "/workers/{worker_id}/pinned"),
        // ── batch workflow start ─────────────────────────────────
        ("POST", "/workflows/batch_start"),
        // ── batch reset by semantic point ────────────────────────
        ("POST", "/workflows/batch_reset"),
        ("GET", "/batches/pending"),
        // ── batch operations ─────────────────────────────────────
        ("GET", "/batch-operations"),
        ("POST", "/batch-operations"),
        ("GET", "/batch-operations/{id}"),
        // ── task priority ────────────────────────────────────────
        ("PATCH", "/tasks/{id}"),
        // ── health & admin ────────────────────────────────────────────────────
        ("GET", "/health"),
        ("GET", "/health/live"),
        ("GET", "/health/ready"),
        // The published OpenAPI 3.1 document for this router.
        ("GET", "/openapi.json"),
        ("GET", "/admin/preflight"),
        ("GET", "/admin/shards/health"),
        ("GET", "/admin/queue-coverage"),
        ("GET", "/admin/status"),
        ("GET", "/admin/config"),
        ("GET", "/admin/overrides"),
        ("GET", "/admin/canary"),
        // Payload-codec key rotation progress: admin-gated, read-only. See docs/api-contract.json.
        ("GET", "/admin/codec/rotation"),
        ("GET", "/admin/version-gates/usage"),
        ("GET", "/admin/version-gates/retirement-check"),
        ("GET", "/admin/workflow-types/reachability"),
        ("GET", "/admin/workflow-types/{workflow_name}/run-defaults"),
        (
            "PATCH",
            "/admin/workflow-types/{workflow_name}/run-defaults",
        ),
        ("GET", "/admin/activity-types/{activity_name}/defaults"),
        ("PATCH", "/admin/activity-types/{activity_name}/defaults"),
        ("GET", "/admin/agents/{kind}/sampling-policy"),
        ("PUT", "/admin/agents/{kind}/sampling-policy"),
        ("DELETE", "/admin/agents/{kind}/sampling-policy"),
        // The TLS key exchange policy of the fleet.
        ("GET", "/admin/tls/key-exchange-policy"),
        ("PUT", "/admin/tls/key-exchange-policy"),
        ("DELETE", "/admin/tls/key-exchange-policy"),
        // Agent profile overlays.
        ("GET", "/agents/{kind}/profile"),
        ("GET", "/agents/{kind}/profile/versions"),
        ("GET", "/agents/{kind}/profile/versions/{version}"),
        ("GET", "/agents/{kind}/profile/diff"),
        ("POST", "/agents/{kind}/profile/activate"),
        ("POST", "/agents/{kind}/profile/rollback"),
        // The refine policy of an agent kind.
        ("GET", "/agents/{kind}/profile/policy"),
        ("PUT", "/agents/{kind}/profile/policy"),
        ("POST", "/agents/{kind}/profile/policy/reset"),
        ("GET", "/agents/{kind}/profile/policy/changes"),
        // Stored DAG versions (issue #3269).
        ("GET", "/stored-dags"),
        ("POST", "/stored-dags/check"),
        ("POST", "/stored-dags"),
        ("GET", "/stored-dags/{name}"),
        ("GET", "/stored-dags/{name}/versions/{hash}"),
        ("GET", "/stored-dags/{name}/activations"),
        ("POST", "/stored-dags/{name}/activate"),
        ("POST", "/stored-dags/{name}/rollback"),
        ("GET", "/admin/retention"),
        ("POST", "/admin/retention/run-now"),
        ("POST", "/admin/workflows/replay-canary"),
        ("GET", "/admin/concurrency"),
        ("GET", "/admin/usage"),
        ("GET", "/admin/debounce"),
        ("GET", "/admin/start-throttle"),
        ("GET", "/admin/quotas"),
        // ── Audit export to a SIEM sink ──────────────────────
        ("GET", "/admin/audit-export"),
        ("POST", "/admin/audit-export/redrive"),
        ("POST", "/admin/audit-export/decommission"),
        ("POST", "/admin/audit-export/reactivate"),
        ("GET", "/admin/rate-limits"),
        ("POST", "/admin/rate-limits/{key}"),
        // ── TTL'd runtime pacing overrides ───────────────────
        ("POST", "/admin/rate-limits/{activity_name}/override"),
        ("DELETE", "/admin/rate-limits/{activity_name}/override"),
        ("POST", "/admin/start-throttle/{workflow_name}/override"),
        ("DELETE", "/admin/start-throttle/{workflow_name}/override"),
        ("GET", "/admin/start-throttle/{workflow_name}/override"),
        ("GET", "/admin/circuits"),
        ("GET", "/admin/circuits/{activity_name}"),
        ("POST", "/admin/circuits/{activity_name}/force-open"),
        ("POST", "/admin/circuits/{activity_name}/force-close"),
        ("GET", "/admin/queues/scaling"),
        // ── task-queue pause/resume ─────────────────────────
        ("GET", "/admin/queues/paused"),
        ("POST", "/admin/queues/{queue_name}/pause"),
        ("POST", "/admin/queues/{queue_name}/resume"),
        // ── fairness key weights ────────────────────────────
        ("GET", "/admin/queues/{queue_name}/fairness"),
        ("POST", "/admin/queues/{queue_name}/fairness/{fairness_key}"),
        (
            "DELETE",
            "/admin/queues/{queue_name}/fairness/{fairness_key}",
        ),
        // ── per-activity-type pause/resume ───────────────────
        ("GET", "/activities"),
        ("GET", "/activities/{activity_name}"),
        ("POST", "/activities/{activity_name}/pause"),
        ("POST", "/activities/{activity_name}/resume"),
        ("GET", "/admin/metrics"),
        ("GET", "/admin/history/exports"),
        ("GET", "/admin/history/export-sample"),
        ("GET", "/admin/external-handoffs"),
        ("GET", "/admin/external-handoffs/{token}"),
        // ── completion triggers ──────────────────────────────────
        ("GET", "/admin/completion-triggers"),
        ("POST", "/admin/completion-triggers"),
        // ── schedules ───────────────────────────────
        ("GET", "/admin/schedules"),
        ("GET", "/admin/schedules/{id}"),
        ("POST", "/admin/schedules/workflow"),
        ("PATCH", "/admin/schedules/{id}"),
        ("POST", "/admin/schedules/{id}/pause"),
        ("POST", "/admin/schedules/{id}/resume"),
        ("POST", "/admin/schedules/{id}/backfill"),
        ("POST", "/admin/schedules/{id}/trigger"),
        ("DELETE", "/admin/schedules/{id}"),
        ("GET", "/admin/schedules/{id}/runs"),
        ("GET", "/admin/schedules/{id}/preview"),
        ("POST", "/admin/schedules/preview"),
        ("GET", "/admin/schedules/herd"),
        ("GET", "/admin/schedules/decisions"),
        ("GET", "/admin/schedules/{id}/decisions"),
        // ── calendars ────────────────────────────────────────────
        ("GET", "/calendars"),
        ("GET", "/calendars/{name}"),
        ("POST", "/calendars"),
        ("PUT", "/calendars/{name}"),
        ("DELETE", "/calendars/{name}"),
        // ── audit ────────────────────────────────────────────────
        ("GET", "/admin/audit"),
        // ── SSE execution event stream ───────────────────────────
        ("GET", "/executions/{exec_id}/events/stream"),
        // ── live list signal ────────────────────────────────────
        ("GET", "/workflows/changes/stream"),
        // ── build routing management ─────────────────────────────
        ("GET", "/admin/build-routing"),
        ("POST", "/admin/build-routing/policies"),
        ("GET", "/admin/build-routing/compat"),
        ("POST", "/admin/build-routing/compat"),
        (
            "DELETE",
            "/admin/build-routing/compat/{build_id}/{compat_with}",
        ),
        ("POST", "/admin/build-routing/retire"),
        // ── percentage build ramp ─────────────────────────────────
        ("POST", "/admin/build-routing/ramp"),
        ("DELETE", "/admin/build-routing/ramp/{queue_name}"),
        // ── admission gates ──────────────────────────────────────
        ("GET", "/admin/gates"),
        ("POST", "/admin/gates"),
        ("DELETE", "/admin/gates/{id}"),
        // ── scoped API tokens ────────────────────────────────────
        ("GET", "/admin/tokens"),
        ("POST", "/admin/tokens"),
        ("DELETE", "/admin/tokens/{id}"),
        // ── stuck-task triage eligibility ────────────────────────
        ("GET", "/admin/queues/{queue_name}/eligibility"),
        ("GET", "/admin/tasks/{id}/eligibility"),
    ]
}

/// Canonical request-body field registry for every mutating management route.
///
/// Each entry is `(method, path_template, fields)` where `fields` is
/// `Some(&[...])` for a structured body or `None` for a free-form body.
/// Compared against `docs/api-contract.json` by the regression test; update
/// both together when adding, removing, or renaming a request field.
#[must_use]
#[allow(clippy::too_many_lines)]
pub const fn management_api_request_fields()
-> &'static [(&'static str, &'static str, Option<&'static [&'static str]>)] {
    &[
        // ── workflows ────────────────────────────────────────────────────────
        (
            "POST",
            "/workflows/{workflow_name}/start",
            Some(&[
                "workflow_id",
                "input",
                "queue",
                "memo",
                "search_attrs",
                "execution_timeout_secs",
                "sla_secs",
                "reuse_policy",
                "conflict_policy",
                "start_at",
                "delay",
                "batch_key",
                "batch_max_size",
                "batch_max_wait",
                "completion_callbacks",
                "idempotency_key",
                "shard_id",
                "residency_key",
                "context_headers",
                "priority",
                "fairness_key",
            ]),
        ),
        (
            "POST",
            "/workflows/{workflow_name}/signal-with-start",
            Some(&[
                "workflow_id",
                "start_input",
                "signal_name",
                "signal_payload",
                "queue",
                "memo",
                "search_attrs",
                "execution_timeout_secs",
                "id_reuse_policy",
                "idempotency_key",
            ]),
        ),
        (
            "POST",
            "/workflows/{workflow_name}/update-with-start",
            Some(&[
                "workflow_id",
                "start_input",
                "update_name",
                "update_args",
                "queue",
                "memo",
                "search_attrs",
                "execution_timeout_secs",
                "id_reuse_policy",
                "idempotency_key",
                "wait_for_stage",
                "timeout_secs",
            ]),
        ),
        // ── batch workflow start ─────────────────────────────────
        ("POST", "/workflows/batch_start", Some(&["items", "atomic"])),
        // ── batch reset by semantic point ────────────────────────
        (
            "POST",
            "/workflows/batch_reset",
            Some(&[
                "filter",
                "reset_point",
                "reason",
                "operator_id",
                "signal_reapply",
                "preview",
            ]),
        ),
        ("POST", "/workflows/{id}/cancel", Some(&["reason"])),
        ("POST", "/workflows/{id}/terminate", Some(&["reason"])),
        (
            "POST",
            "/workflows/{id}/rerun",
            Some(&["input", "workflow_id"]),
        ),
        ("POST", "/workflows/{id}/pause", Some(&["reason"])),
        ("POST", "/workflows/{id}/resume", Some(&[])),
        (
            "PATCH",
            "/workflows/{id}/triage",
            Some(&["owner", "severity", "note"]),
        ),
        // Bodyless POST (the execution id is the path param). Listed with an empty field set,
        // matching the resume/retry-now precedent.
        ("POST", "/workflows/{id}/replay-diagnosis", Some(&[])),
        ("POST", "/workflows/{id}/erase-payloads", Some(&["reason"])),
        (
            "POST",
            "/workflows/{id}/legal-hold",
            Some(&["reason", "hold_until"]),
        ),
        ("POST", "/workflows/{id}/legal-hold/release", Some(&[])),
        (
            "POST",
            "/workflows/{id}/activities/{activity_exec_id}/retry-now",
            Some(&[]),
        ),
        (
            "POST",
            "/workflows/{id}/activities/{activity_exec_id}/fail-now",
            Some(&["reason"]),
        ),
        (
            "POST",
            "/workflows/{id}/completion-deliveries/{delivery_id}/redrive",
            Some(&[]),
        ),
        (
            "POST",
            "/workflows/{id}/reset",
            Some(&[
                "reset_to_event_id",
                "reset_point",
                "reason",
                "operator_id",
                "signal_reapply",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/fork",
            Some(&[
                "fork_point",
                "reason",
                "operator_id",
                "effects",
                "workflow_id",
                "input",
                "activity_overrides",
            ]),
        ),
        ("POST", "/workflows/{id}/signal/{signal_name}", None), // free-form
        // An answer body is the answer type of its kind.
        (
            "POST",
            "/workflows/{id}/agent-answers/approval/{signal_name}",
            Some(&["verdict", "arguments", "reason"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/authorization/{signal_name}",
            Some(&["outcome", "reason"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/demotion/{signal_name}",
            Some(&["target", "cleared_by", "reason"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/reconcile/{signal_name}",
            Some(&["verdict", "answered_by"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/undo/{signal_name}",
            Some(&["requested_by"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-compensation",
            Some(&["calls", "requested_by"]),
        ),
        (
            "POST",
            "/workflows/{id}/query/{query_name}",
            Some(&["args"]),
        ),
        // ── business-id ("latest run") variants ──────────────────
        // Bodies mirror the exec-id counterparts exactly. The by-id handlers delegate to them
        // after they resolve workflow_name/workflow_id.
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}",
            None, // free-form
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}",
            Some(&["verdict", "arguments", "reason"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}",
            Some(&["outcome", "reason"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}",
            Some(&["target", "cleared_by", "reason"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}",
            Some(&["verdict", "answered_by"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}",
            Some(&["requested_by"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
            Some(&["args"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/cancel",
            Some(&["reason"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/pause",
            Some(&["reason"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/resume",
            Some(&[]),
        ),
        (
            "POST",
            "/workflows/{id}/update/{update_name}",
            Some(&["input"]),
        ),
        // ── DAGs ─────────────────────────────────────────────────────────────
        (
            "POST",
            "/dags/{dag_name}/runs/{run_exec_id}/retry",
            Some(&["from_nodes", "reason", "operator_id", "dry_run"]),
        ),
        ("POST", "/dags/{dag_name}/trigger", Some(&["conf"])),
        (
            "PATCH",
            "/dags/{dag_name}",
            Some(&[
                "paused",
                "schedule_expr",
                "timezone",
                "catchup",
                "max_active_runs",
                "jitter_secs",
                "overlap_policy",
                "buffer_all_max",
                "clear_override",
                "reason",
            ]),
        ),
        // Run-default overrides of a workflow type.
        (
            "PATCH",
            "/admin/workflow-types/{workflow_name}/run-defaults",
            Some(&[
                "sla_secs",
                "execution_timeout_secs",
                "chain_execution_timeout_secs",
                "concurrency_limit",
                "quota_max_active_executions",
                "quota_max_history_bytes",
                "quota_max_dead_letters",
                "retry_max_attempts",
                "retry_initial_interval_ms",
                "retry_max_interval_ms",
                "clear_override",
                "reason",
                "recompute_in_flight",
            ]),
        ),
        // Default overrides of an activity type.
        (
            "PATCH",
            "/admin/activity-types/{activity_name}/defaults",
            Some(&[
                "retry_max_attempts",
                "retry_initial_interval_ms",
                "retry_max_interval_ms",
                "start_to_close_ms",
                "heartbeat_timeout_ms",
                "schedule_to_start_ms",
                "schedule_to_close_ms",
                "max_concurrent",
                "clear_override",
                "reason",
            ]),
        ),
        // The sampling policy of an agent kind.
        (
            "PUT",
            "/admin/agents/{kind}/sampling-policy",
            Some(&["policy"]),
        ),
        ("DELETE", "/admin/agents/{kind}/sampling-policy", Some(&[])),
        // The TLS key exchange policy of the fleet.
        (
            "PUT",
            "/admin/tls/key-exchange-policy",
            Some(&["key_exchange"]),
        ),
        ("DELETE", "/admin/tls/key-exchange-policy", Some(&[])),
        // Agent profile overlays. A rollback takes no field.
        (
            "POST",
            "/agents/{kind}/profile/activate",
            Some(&["version", "expected_active"]),
        ),
        ("POST", "/agents/{kind}/profile/rollback", Some(&[])),
        // The refine policy. A reset takes no field.
        (
            "PUT",
            "/agents/{kind}/profile/policy",
            Some(&["policy", "expected_revision"]),
        ),
        ("POST", "/agents/{kind}/profile/policy/reset", Some(&[])),
        // Stored DAG versions. The check body is the document itself.
        ("POST", "/stored-dags/check", None), // free-form
        (
            "POST",
            "/stored-dags",
            Some(&["document", "activate", "expected_active"]),
        ),
        (
            "POST",
            "/stored-dags/{name}/activate",
            Some(&["hash", "expected_active"]),
        ),
        ("POST", "/stored-dags/{name}/rollback", Some(&[])),
        // ── dead-letter queue ─────────────────────────────────────────────────
        (
            "POST",
            "/dead-letters/replay",
            Some(&[
                "dead_letter_id",
                "activity_name",
                "workflow_name",
                "queue_name",
                "min_attempts",
                "task_type",
                "failed_after",
                "failed_before",
                "error_class",
                "dlq_reason",
                "failure_signature",
                "shard_id",
                "limit",
                "dry_run",
                "spread_secs",
            ]),
        ),
        (
            "POST",
            "/dead-letters/discard",
            Some(&[
                "dead_letter_id",
                "activity_name",
                "workflow_name",
                "queue_name",
                "min_attempts",
                "task_type",
                "failed_after",
                "failed_before",
                "error_class",
                "dlq_reason",
                "failure_signature",
                "shard_id",
                "limit",
                "dry_run",
            ]),
        ),
        ("POST", "/dead-letters/{id}/replay", Some(&[])),
        (
            "POST",
            "/dlq/redrive",
            Some(&[
                "queue",
                "shard_id",
                "workflow_name",
                "dead_lettered_after",
                "dead_lettered_before",
                "error_contains",
                "dead_letter_ids",
                "max",
                "dry_run",
                "reason",
                "spread_secs",
            ]),
        ),
        // ── external activity handoff ─────────────────────────────────────────
        (
            "POST",
            "/activities/external/{token}/complete",
            Some(&["output"]),
        ),
        (
            "POST",
            "/activities/external/{token}/fail",
            Some(&["error", "retryable"]),
        ),
        (
            "POST",
            "/activities/external/{token}/heartbeat",
            Some(&["extend_by_secs"]),
        ),
        // ── workers ───────────────────────────────────────────────────────────
        ("POST", "/workers/{worker_id}/drain", Some(&["deadline_at"])),
        // ── batch operations ──────────────────────────────────────────────────
        ("PATCH", "/tasks/{id}", Some(&["priority"])),
        (
            "POST",
            "/batch-operations",
            Some(&[
                "action",
                "filter",
                "signal_name",
                "signal_payload",
                "idempotency_key",
                "created_by",
                "dry_run",
            ]),
        ),
        // ── admin ─────────────────────────────────────────────────────────────
        (
            "POST",
            "/admin/completion-triggers",
            Some(&[
                "id",
                "source_workflow_name",
                "terminal_states",
                "target_workflow_name",
                "input_mapping",
                "queue_name",
                "condition",
            ]),
        ),
        ("POST", "/admin/retention/run-now", Some(&[])),
        (
            "POST",
            "/admin/rate-limits/{key}",
            Some(&["refill_rate", "burst"]),
        ),
        // ── TTL'd runtime pacing overrides ───────────────────────
        (
            "POST",
            "/admin/rate-limits/{activity_name}/override",
            Some(&["refill_rate", "burst", "ttl_secs"]),
        ),
        (
            "DELETE",
            "/admin/rate-limits/{activity_name}/override",
            Some(&[]),
        ),
        (
            "POST",
            "/admin/start-throttle/{workflow_name}/override",
            Some(&["refill_per_sec", "burst", "ttl_secs"]),
        ),
        (
            "DELETE",
            "/admin/start-throttle/{workflow_name}/override",
            Some(&[]),
        ),
        // ── audit export ────────────────────────────────────
        (
            "POST",
            "/admin/audit-export/redrive",
            Some(&["shard", "to_seq", "before"]),
        ),
        ("POST", "/admin/audit-export/decommission", Some(&["shard"])),
        ("POST", "/admin/audit-export/reactivate", Some(&["shard"])),
        (
            "POST",
            "/admin/schedules/workflow",
            Some(&[
                "workflow_name",
                "schedule_expr",
                "input",
                "max_active_runs",
                "catchup",
                "paused",
                "queue_name",
                "calendar",
                "skip_policy",
                "catchup_policy",
                "catchup_window_secs",
                "timezone",
                "jitter_secs",
                "overlap_policy",
                "buffer_all_max",
                "consecutive_failure_limit",
                "end_at",
                "max_runs",
                "retry_policy",
            ]),
        ),
        (
            "PATCH",
            "/admin/schedules/{id}",
            Some(&[
                "schedule_expr",
                "timezone",
                "input",
                "catchup",
                "max_active_runs",
                "queue_name",
                "jitter_secs",
                "overlap_policy",
                "buffer_all_max",
                "calendar",
                "skip_policy",
                "consecutive_failure_limit",
                "end_at",
                "max_runs",
                "catchup_policy",
                "catchup_window_secs",
                "retry_policy",
                "clear_override",
                "reason",
                "workflow_name",
            ]),
        ),
        ("POST", "/admin/schedules/{id}/pause", Some(&["reason"])),
        // Resume accepts `reason` for symmetry with pause, then ignores it. Resume clears
        // pause_reason, and AuditRecord has no free-text notes field.
        ("POST", "/admin/schedules/{id}/resume", Some(&["reason"])),
        (
            "POST",
            "/admin/schedules/{id}/backfill",
            Some(&["from", "to", "dry_run", "include_paused", "max_count"]),
        ),
        (
            "POST",
            "/admin/schedules/{id}/trigger",
            Some(&["reason", "overlap_policy"]),
        ),
        ("DELETE", "/admin/schedules/{id}", Some(&[])),
        // ── calendars ────────────────────────────────────────────
        ("POST", "/calendars", Some(&["name", "description"])),
        ("PUT", "/calendars/{name}", Some(&["exclusion_dates"])),
        ("DELETE", "/calendars/{name}", Some(&[])),
        // ── build routing ────────────────────────────────────────
        (
            "POST",
            "/admin/build-routing/policies",
            Some(&["queue_name", "build_id", "deployment_name"]),
        ),
        (
            "POST",
            "/admin/build-routing/compat",
            Some(&["build_id", "compatible_with"]),
        ),
        (
            "DELETE",
            "/admin/build-routing/compat/{build_id}/{compat_with}",
            Some(&[]),
        ),
        ("POST", "/admin/build-routing/retire", Some(&["build_id"])),
        // ── percentage build ramp ─────────────────────────────────
        (
            "POST",
            "/admin/build-routing/ramp",
            Some(&["queue_name", "target_build_id", "ramp_percent"]),
        ),
        (
            "DELETE",
            "/admin/build-routing/ramp/{queue_name}",
            Some(&[]),
        ),
        // ── schedule preview ─────────────────────────────────────
        (
            "POST",
            "/admin/schedules/preview",
            Some(&[
                "schedule_expr",
                "timezone",
                "catchup",
                "max_active_runs",
                "paused",
                "jitter_secs",
                "overlap_policy",
                "buffer_all_max",
                "calendar",
                "skip_policy",
                "count",
                "from",
            ]),
        ),
        // ── admission gates ──────────────────────────────────────
        (
            "POST",
            "/admin/gates",
            Some(&[
                "scope_kind",
                "scope_value",
                "reason",
                "message",
                "expires_at",
            ]),
        ),
        ("DELETE", "/admin/gates/{id}", Some(&[])),
        // ── task-queue pause/resume ─────────────────────────
        (
            "POST",
            "/admin/queues/{queue_name}/pause",
            Some(&["reason", "shard_id"]),
        ),
        (
            "POST",
            "/admin/queues/{queue_name}/resume",
            Some(&["shard_id"]),
        ),
        // ── fairness key weights ────────────────────────────
        (
            "POST",
            "/admin/queues/{queue_name}/fairness/{fairness_key}",
            Some(&["weight"]),
        ),
        (
            "DELETE",
            "/admin/queues/{queue_name}/fairness/{fairness_key}",
            Some(&[]),
        ),
        // ── per-activity-type pause/resume ───────────────────
        //
        // Both bodies are optional; resume carries no fields at all (it deletes
        // the pause row, so there is no provenance for a field to set).
        (
            "POST",
            "/activities/{activity_name}/pause",
            Some(&["reason", "actor"]),
        ),
        ("POST", "/activities/{activity_name}/resume", Some(&[])),
        // ── scoped API tokens ────────────────────────────────────
        (
            "POST",
            "/admin/tokens",
            Some(&["name", "scope", "expires_at", "tenant"]),
        ),
        ("DELETE", "/admin/tokens/{id}", Some(&[])),
        (
            "POST",
            "/admin/workflows/replay-canary",
            Some(&["sample_size", "workflow_name", "queue_name"]),
        ),
    ]
}

/// Canonical success-response field registry for every management route.
///
/// Each entry is `(method, path_template, fields)` where `fields` is
/// `Some(&[...])` for a structured object response or `None` for a free-form
/// response (array, external model, or polymorphic).  Compared against
/// `docs/api-contract.json` by the regression test; update both together when
/// adding, removing, or renaming a top-level response field.
#[must_use]
#[allow(clippy::too_many_lines)]
pub const fn management_api_response_fields()
-> &'static [(&'static str, &'static str, Option<&'static [&'static str]>)] {
    &[
        // ── workflows ────────────────────────────────────────────────────────
        ("GET", "/workflows", None), // Vec<WorkflowExecution>
        (
            "GET",
            "/workflows/count",
            Some(&[
                "status",
                "as_of",
                "groups",
                "total",
                "truncated",
                "unavailable_shards",
            ]),
        ),
        // Free-form envelope { summaries, next_cursor }.
        ("GET", "/workflows/summaries", None),
        (
            "GET",
            "/workflows/{id}",
            Some(&[
                "parent_id",
                "execution",
                "history",
                "external_handoffs",
                "last_completion_result",
                "last_error",
                "scheduled_time",
                "history_truncated",
                "history_endpoint",
                "legal_hold",
            ]),
        ),
        (
            "GET",
            "/workflows/{id}/history",
            Some(&["events", "next_cursor", "total_events", "last_event_id"]),
        ),
        (
            "GET",
            "/workflows/{id}/result",
            Some(&["state", "output", "error", "completed_at"]),
        ),
        ("GET", "/workflows/{id}/history/export", None), // HistoryExportDocument (external)
        ("GET", "/workflows/{id}/archived-history", None), // HistoryExportDocument (external)
        (
            "GET",
            "/workflows/{id}/children",
            // `status` + `unavailable_shards` are additive. The traversal spans every shard, and
            // cross-shard child placement makes an unreachable shard routine. So it degrades to a
            // `200 partial` that names the shard, not a `500`.
            Some(&["items", "next_cursor", "status", "unavailable_shards"]),
        ),
        (
            "GET",
            "/workflows/{id}/stack",
            Some(&[
                "exec_id",
                "workflow_id",
                "workflow_name",
                "state",
                "is_terminal",
                "pending_activities",
                "pending_external_handoffs",
                "pending_local_activities",
                "pending_timers",
                "pending_signals",
                "buffered_signals",
                "pending_child_workflows",
                "checkpoints_truncated_for_budget",
                "last_event_id",
            ]),
        ),
        (
            "GET",
            "/workflows/{id}/timeline",
            Some(&[
                "exec_id",
                "workflow_id",
                "workflow_name",
                "state",
                "steps",
                "rollup",
            ]),
        ),
        (
            "GET",
            "/workflows/{id}/tree",
            // The body is polymorphic. The default is the nested tree (`root` carries `children`).
            // `?summary=true` gives the per-state descendant roll-up (`root` is a compact ref, plus
            // `counts`/`total_descendants`). Both shapes' top-level fields are enumerated here so
            // the registry ↔ contract cross-check covers the union. `truncation_reason` is omitted
            // when absent (skip_serializing_if) but declared for the same reason.
            Some(&[
                "root",
                "node_count",
                "max_depth_reached",
                "truncated",
                "truncation_reason",
                "truncated_parent_ids",
                "truncated_parents_capped",
                "limits",
                "status",
                "unavailable_shards",
                "counts",
                "total_descendants",
                "retained_summary_parent_ids",
            ]),
        ),
        (
            "GET",
            "/workflows/{id}/logs",
            // Nested `lines[]` fields (`seq`, `level`, `message`, `occurred_at`,
            // `truncation_marker`) are documented in the route's contract description, following
            // the `/stack` precedent.
            Some(&[
                "execution_id",
                "lines",
                "next_cursor",
                "total_lines",
                "truncated",
            ]),
        ),
        (
            "GET",
            "/workflows/{id}/diagnose",
            // `blocked_on` is an internally-tagged, snake_case discriminated object whose
            // per-variant fields are documented in the route's contract description (the `/stack`
            // precedent for nested shapes). `blocked_on`, `last_event_at`, `terminal_outcome` and
            // `wait_set_reason` are omitted when absent (skip_serializing_if) but declared here so
            // the registry <-> contract cross-check covers them.
            Some(&[
                "execution_id",
                "workflow_id",
                "workflow_name",
                "state",
                "health",
                "blocked_on",
                "summary",
                "last_event_age_seconds",
                "last_event_at",
                "terminal_outcome",
                "contributing_reason_codes",
                "wait_set",
                "wait_set_reason",
            ]),
        ),
        (
            "GET",
            "/workflows/{id}/awaitables",
            // `wait_set_reason` is omitted when absent (skip_serializing_if) but declared here so
            // the registry ↔ contract cross-check covers it.
            Some(&[
                "execution_id",
                "workflow_id",
                "workflow_name",
                "state",
                "is_terminal",
                "wait_set",
                "wait_set_reason",
                "awaitables",
                "truncated",
                "truncated_kinds",
                "category_cap",
            ]),
        ),
        (
            "GET",
            "/workflows/{id}/run-chain",
            Some(&["head_unknown", "workflow_id", "runs"]),
        ),
        (
            "POST",
            "/workflows/{id}/replay-diagnosis",
            // `divergence`, `failure`, and `summary` are omitted when absent (skip_serializing_if)
            // but are declared here so the registry ↔ contract cross-check covers them.
            Some(&[
                "execution_id",
                "workflow_name",
                "state",
                "diagnosis",
                "events_replayed",
                "divergence",
                "failure",
                "summary",
                "message",
            ]),
        ),
        // Ephemeral workflow progress SSE stream: text/event-stream, no JSON body. Frames: `event:
        // progress` (data = the chunk JSON, `id:` = monotonic seq), a terminal `event: end`, or
        // `event: error`. An activity chunk is an `event: activity` frame with no `id:`.
        ("GET", "/workflows/{id}/stream", None),
        // Durable output stream: text/event-stream, free-form.
        ("GET", "/workflows/{id}/stream/durable", None),
        (
            "POST",
            "/workflows/{workflow_name}/start",
            // The 201 body: a normal start, or a batch that flushed at once. With an
            // idempotency_key it also carries started_fresh and deduplicated. A deferred start
            // (debounce, batch or throttle) is a 202 with its own fields. The contract lists those
            // under `additional_responses`.
            Some(&[
                "execution_id",
                "workflow_name",
                "workflow_id",
                "state",
                "batched",
                "flushed",
                "started_fresh",
                "deduplicated",
                "shard_id",
            ]),
        ),
        (
            "POST",
            "/workflows/{workflow_name}/signal-with-start",
            Some(&[
                "execution_id",
                "workflow_name",
                "workflow_id",
                "state",
                "started_fresh",
                "signal_delivered",
            ]),
        ),
        (
            "POST",
            "/workflows/{workflow_name}/update-with-start",
            Some(&[
                "execution_id",
                "workflow_name",
                "workflow_id",
                "state",
                "started_fresh",
                "update_id",
                "result",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/cancel",
            Some(&[
                "ok",
                "execution_id",
                "state",
                "reason",
                "newly_cancelled",
                "failed_task_count",
                "deferred",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/terminate",
            Some(&[
                "ok",
                "execution_id",
                "state",
                "reason",
                "newly_terminated",
                "failed_task_count",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/rerun",
            Some(&[
                "ok",
                "execution_id",
                "workflow_name",
                "workflow_id",
                "state",
                "reran_from",
                "source_prior_state",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/pause",
            Some(&[
                "ok",
                "execution_id",
                "state",
                "reason",
                "actor",
                "newly_paused",
                "paused_at",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/resume",
            Some(&[
                "ok",
                "execution_id",
                "state",
                "actor",
                "pause_duration_secs",
                "newly_resumed",
            ]),
        ),
        (
            "PATCH",
            "/workflows/{id}/triage",
            Some(&[
                "execution_id",
                "owner",
                "severity",
                "note",
                "changed_fields",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/erase-payloads",
            Some(&[
                "execution_id",
                "events_scrubbed",
                "fields_tombstoned",
                "execution_row_scrubbed",
                "summary_scrubbed",
                "signals_scrubbed",
                "logs_deleted",
                "stream_chunks_deleted",
                "ledger_rows_deleted",
                "entity_states_scrubbed",
                "completion_deliveries_scrubbed",
                "dead_letters_scrubbed",
                "trigger_outbox_rows_deleted",
                "children",
                "skipped_children",
                "failures",
                "trigger_targets",
                "skipped_trigger_targets",
                "prior_residences",
                "retired_residences",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/legal-hold",
            Some(&[
                "execution_id",
                "held",
                "legal_hold_reason",
                "legal_hold_actor",
                "legal_hold_set_at",
                "legal_hold_until",
                "newly_held",
                "released",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/legal-hold/release",
            Some(&[
                "execution_id",
                "held",
                "legal_hold_reason",
                "legal_hold_actor",
                "legal_hold_set_at",
                "legal_hold_until",
                "newly_held",
                "released",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/activities/{activity_exec_id}/retry-now",
            Some(&[
                "ok",
                "execution_id",
                "activity_exec_id",
                "queue",
                "next_retry_at",
                "advanced",
                "already_eligible",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/activities/{activity_exec_id}/fail-now",
            Some(&[
                "ok",
                "execution_id",
                "activity_exec_id",
                "activity_name",
                "queue",
                "forced",
                "already_forced",
                "error_type",
            ]),
        ),
        (
            "GET",
            "/workflows/{id}/completion-deliveries",
            Some(&[
                "delivery_id",
                "callback_index",
                "target_url",
                "terminal_state",
                "state",
                "attempt",
                "max_attempts",
                "next_attempt_at",
                "last_status",
                "last_error",
                "created_at",
                "delivered_at",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/completion-deliveries/{delivery_id}/redrive",
            Some(&[
                "ok",
                "execution_id",
                "delivery_id",
                "outcome",
                "current_state",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/reset",
            Some(&[
                "new_exec_id",
                "reset_from_exec_id",
                "reset_to_event_id",
                "events_carried_over",
                "source_tasks_cancelled",
                "source_timers_removed",
                "source_signals_dropped",
                "source_signals_buffered",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/fork",
            Some(&[
                "new_exec_id",
                "workflow_id",
                "forked_from_exec_id",
                "fork_event_id",
                "events_carried_over",
                "effects",
            ]),
        ),
        (
            "POST",
            "/workflows/{id}/signal/{signal_name}",
            // `routed_execution_id` is present only when the request's execution id differed from
            // the live retry attempt the signal actually landed on; omitted otherwise.
            Some(&["ok", "signal_delivered", "routed_execution_id"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/approval/{signal_name}",
            Some(&["ok", "signal_delivered", "routed_execution_id"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/authorization/{signal_name}",
            Some(&["ok", "signal_delivered", "routed_execution_id"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/demotion/{signal_name}",
            Some(&["ok", "signal_delivered", "routed_execution_id"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/reconcile/{signal_name}",
            Some(&["ok", "signal_delivered", "routed_execution_id"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-answers/undo/{signal_name}",
            Some(&["ok", "signal_delivered", "routed_execution_id"]),
        ),
        (
            "POST",
            "/workflows/{id}/agent-compensation",
            Some(&[
                "execution_id",
                "workflow_name",
                "workflow_id",
                "state",
                "started_fresh",
                "signal_delivered",
            ]),
        ),
        ("GET", "/workflows/{id}/queries", None), // Vec<String> query names
        ("GET", "/workflows/{id}/query/{query_name}", None), // opaque handler return
        (
            "POST",
            "/workflows/{id}/query/{query_name}",
            Some(&["result"]),
        ), // {"result": <value>}
        // ── business-id ("latest run") variants ──────────────────
        // describe/result/stack/children delegate an unchanged body. The
        // X-Harvest-Execution-Id header carries the resolved execution_id. signal/query
        // re-wrap the body to surface execution_id. cancel/pause/resume mirror the exec-id
        // body, which already carries it.
        (
            "GET",
            "/workflows/by-id/{workflow_name}/{workflow_id}",
            None,
        ),
        (
            "GET",
            "/workflows/by-id/{workflow_name}/{workflow_id}/result",
            None,
        ),
        (
            "GET",
            "/workflows/by-id/{workflow_name}/{workflow_id}/stack",
            None,
        ),
        (
            "GET",
            "/workflows/by-id/{workflow_name}/{workflow_id}/children",
            None,
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}",
            Some(&[
                "execution_id",
                "ok",
                "signal_delivered",
                "routed_execution_id",
            ]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}",
            Some(&[
                "execution_id",
                "ok",
                "signal_delivered",
                "routed_execution_id",
            ]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}",
            Some(&[
                "execution_id",
                "ok",
                "signal_delivered",
                "routed_execution_id",
            ]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}",
            Some(&[
                "execution_id",
                "ok",
                "signal_delivered",
                "routed_execution_id",
            ]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}",
            Some(&[
                "execution_id",
                "ok",
                "signal_delivered",
                "routed_execution_id",
            ]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}",
            Some(&[
                "execution_id",
                "ok",
                "signal_delivered",
                "routed_execution_id",
            ]),
        ),
        (
            "GET",
            "/workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
            Some(&["execution_id", "result"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
            Some(&["execution_id", "result"]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/cancel",
            Some(&[
                "ok",
                "execution_id",
                "state",
                "reason",
                "newly_cancelled",
                "failed_task_count",
                "deferred",
            ]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/pause",
            Some(&[
                "ok",
                "execution_id",
                "state",
                "reason",
                "actor",
                "newly_paused",
                "paused_at",
            ]),
        ),
        (
            "POST",
            "/workflows/by-id/{workflow_name}/{workflow_id}/resume",
            Some(&[
                "ok",
                "execution_id",
                "state",
                "actor",
                "pause_duration_secs",
                "newly_resumed",
            ]),
        ),
        ("POST", "/workflows/{id}/update/{update_name}", None), // polymorphic admitted/completed/failed
        ("GET", "/workflows/{id}/update/{update_id}/result", None), // polymorphic completed/failed
        // ── DAGs ─────────────────────────────────────────────────────────────
        ("GET", "/dags", None),                 // Vec<DagSummary>
        ("GET", "/dags/{dag_name}/runs", None), // Vec<WorkflowExecution>
        (
            "GET",
            "/dags/{dag_name}/runs/{run_exec_id}",
            Some(&[
                "run_exec_id",
                "dag_name",
                "state",
                "started_at",
                "finished_at",
                "nodes",
            ]),
        ),
        (
            "POST",
            "/dags/{dag_name}/runs/{run_exec_id}/retry",
            Some(&[
                "dry_run",
                "dag_name",
                "source_run_exec_id",
                "reset_to_event_id",
                "nodes_to_re_execute",
                "nodes_carried_over",
                "new_run_exec_id",
                "events_carried_over",
            ]),
        ),
        ("POST", "/dags/{dag_name}/trigger", None), // StartWorkflowResponse
        ("PATCH", "/dags/{dag_name}", None),        // HarvestSchedule (external model)
        // ── dead-letter queue ─────────────────────────────────────────────────
        ("GET", "/dead-letters", None), // Vec<DeadLetter> (external model)
        (
            "GET",
            "/dead-letters/aggregate",
            // `status` + `unavailable_shards` added additively: an unreachable shard degrades the
            // aggregate to `200 partial` rather than failing the whole request.
            Some(&[
                "total",
                "filtered_total",
                "groups",
                "truncated",
                "status",
                "unavailable_shards",
            ]),
        ),
        (
            "POST",
            "/dead-letters/replay",
            Some(&[
                "matched", "acted_on", "skipped", "ids", "dry_run", "failures",
            ]),
        ),
        (
            "POST",
            "/dead-letters/discard",
            Some(&[
                "matched", "acted_on", "skipped", "ids", "dry_run", "failures",
            ]),
        ),
        (
            "POST",
            "/dead-letters/{id}/replay",
            Some(&["ok", "dead_letter_id", "task_id"]),
        ),
        (
            "POST",
            "/dlq/redrive",
            Some(&[
                "matched", "redriven", "skipped", "failed", "ids", "dry_run", "failures",
            ]),
        ),
        // ── external activity handoff ─────────────────────────────────────────
        (
            "POST",
            "/activities/external/{token}/complete",
            Some(&["ok", "newly_resolved", "status", "current_state"]),
        ),
        (
            "POST",
            "/activities/external/{token}/fail",
            Some(&["ok", "newly_resolved", "status", "current_state"]),
        ),
        (
            "POST",
            "/activities/external/{token}/heartbeat",
            Some(&["ok", "newly_resolved", "status", "current_state"]),
        ),
        // ── workers ───────────────────────────────────────────────────────────
        ("GET", "/workers", None), // Vec<WorkerRow> (external model)
        ("GET", "/workers/{worker_id}", None), // WorkerRow (external model)
        (
            "GET",
            "/workers/{worker_id}/pinned",
            Some(&[
                "execution_id",
                "workflow_name",
                "workflow_id",
                "state",
                "queue_name",
                "started_at",
                "sticky_until",
            ]),
        ),
        (
            "GET",
            "/workers/health",
            // `status` + `unavailable_shards` added additively: an unreachable shard degrades to
            // `200 partial` (totals reflect the reachable shards) rather than a `500`.
            Some(&[
                "healthy",
                "stale",
                "draining",
                "by_queue",
                "by_shard",
                "status",
                "unavailable_shards",
            ]),
        ),
        ("GET", "/workers/drain-preview", None), // Vec<DrainPreviewItem>
        (
            "POST",
            "/workers/{worker_id}/drain",
            Some(&[
                "worker_id",
                "outcome",
                "in_flight_count",
                "drain_deadline_at",
                "shard_ids",
                "unavailable_shards",
            ]),
        ),
        // ── batch reset by semantic point ────────────────────────
        (
            "POST",
            "/workflows/batch_reset",
            Some(&[
                "status",
                "preview",
                "total",
                "reset_count",
                "skipped_count",
                "items",
                "unavailable_shards",
            ]),
        ),
        // ── batch operations ──────────────────────────────────────────────────
        ("GET", "/batch-operations", None), // Vec<BatchJobView> (external model)
        // Polymorphic: 202 `{batch_job_id}` (real submit) or 200 preview (`dry_run: true`). As for
        // GET /workflows/{id}/stack and GET /admin/build-routing, every TOP-LEVEL field of both
        // shapes is listed here AND in the contract's success_response.fields. The two must match
        // exactly. `notes` covers the 202-vs-200 polymorphism and the NESTED per_shard / sample /
        // unavailable_shards object shapes.
        (
            "POST",
            "/batch-operations",
            Some(&[
                "batch_job_id",
                "dry_run",
                "action",
                "filter",
                "matched_count",
                "per_shard",
                "sample",
                "sample_cap",
                "sample_truncated",
                "status",
                "unavailable_shards",
            ]),
        ),
        ("GET", "/batch-operations/{id}", None), // BatchJobView (external model)
        (
            "PATCH",
            "/tasks/{id}",
            Some(&["task_id", "priority", "updated"]),
        ),
        // ── health & admin ────────────────────────────────────────────────────
        (
            "GET",
            "/health",
            Some(&[
                "runtime_ready",
                "worker_id",
                "queues",
                "dag_count",
                "scheduler",
                "shard_readiness_enforced",
                "shard_readiness",
            ]),
        ),
        ("GET", "/health/live", Some(&["alive", "draining"])),
        (
            "GET",
            "/health/ready",
            Some(&[
                "ready",
                "runtime_ready",
                "draining",
                "database_reachable",
                "shard_readiness_enforced",
                "shard_readiness",
                "reasons",
            ]),
        ),
        // The OpenAPI document itself, a free-form JSON object.
        ("GET", "/openapi.json", None),
        (
            "GET",
            "/admin/preflight",
            Some(&["overall_status", "observed_at", "version", "checks"]),
        ),
        (
            "GET",
            "/admin/shards/health",
            Some(&[
                "overall_readiness",
                "observed_at",
                "freshness_window_secs",
                "candidate_shard",
                "shards",
            ]),
        ),
        (
            "GET",
            "/admin/queue-coverage",
            // `sample_task_ids`/`sample_execution_ids`/`shard_breakdown` are nested inside items[].
            // The contract description documents them. This list holds top-level fields only, as
            // for /admin/workflow-types/reachability.
            Some(&[
                "status",
                "observed_at",
                "filter",
                "uncovered",
                "total_uncovered_queues",
                "items",
                "shards",
                "excluded_paused_queues",
                "unpolled_declared_queues",
            ]),
        ),
        (
            "GET",
            "/admin/status",
            Some(&["status", "as_of", "subsystems", "unavailable_shards"]),
        ),
        (
            "GET",
            "/admin/config",
            Some(&[
                "worker",
                "payload_caps",
                "shard_topology",
                "features",
                "pool",
                "overrides",
                "tls",
            ]),
        ),
        (
            "GET",
            "/admin/overrides",
            Some(&[
                "schedule_overrides",
                "run_default_overrides",
                "activity_default_overrides",
                "unavailable_shards",
            ]),
        ),
        (
            "GET",
            "/admin/canary",
            // `probes[]` entries carry queue/shard/last_success_at/
            // age_of_last_success_secs/last_roundtrip_ms/success_count/
            // failure_count/stale — nested, documented in the contract
            // description; this list is top-level fields only.
            Some(&[
                "status",
                "as_of",
                "staleness_window_secs",
                "probes",
                "unavailable_shards",
            ]),
        ),
        (
            "GET",
            "/admin/version-gates/usage",
            Some(&["status", "observed_at", "filters", "items", "shards"]),
        ),
        (
            "GET",
            "/admin/version-gates/retirement-check",
            Some(&[
                "status",
                "safe_to_retire",
                "observed_at",
                "filters",
                "blockers",
                "shards",
            ]),
        ),
        (
            "GET",
            "/admin/workflow-types/reachability",
            // `sample_execution_ids` is nested inside items[]. The contract description documents
            // it. This list holds top-level fields only, as for next_retry_at/input on /stack.
            Some(&[
                "status",
                "observed_at",
                "filter",
                "orphaned",
                "total_orphaned_executions",
                "items",
                "shards",
            ]),
        ),
        // `recompute` is present only on a PATCH that asked for one, so it is not listed.
        (
            "GET",
            "/admin/workflow-types/{workflow_name}/run-defaults",
            Some(&["workflow_name", "code", "override", "effective"]),
        ),
        (
            "PATCH",
            "/admin/workflow-types/{workflow_name}/run-defaults",
            Some(&["workflow_name", "code", "override", "effective"]),
        ),
        (
            "GET",
            "/admin/activity-types/{activity_name}/defaults",
            Some(&["activity_name", "local", "code", "override", "effective"]),
        ),
        (
            "PATCH",
            "/admin/activity-types/{activity_name}/defaults",
            Some(&["activity_name", "local", "code", "override", "effective"]),
        ),
        // The sampling policy of an agent kind.
        (
            "GET",
            "/admin/agents/{kind}/sampling-policy",
            Some(&["kind", "revision", "policy", "audit"]),
        ),
        (
            "PUT",
            "/admin/agents/{kind}/sampling-policy",
            Some(&["kind", "revision", "old", "new"]),
        ),
        (
            "DELETE",
            "/admin/agents/{kind}/sampling-policy",
            Some(&["kind", "revision", "old", "new"]),
        ),
        // The TLS key exchange policy of the fleet.
        (
            "GET",
            "/admin/tls/key-exchange-policy",
            Some(&["key_exchange", "config", "stored", "stats"]),
        ),
        (
            "PUT",
            "/admin/tls/key-exchange-policy",
            Some(&["old", "new", "revision", "key_exchange"]),
        ),
        (
            "DELETE",
            "/admin/tls/key-exchange-policy",
            Some(&["old", "new", "revision", "key_exchange"]),
        ),
        // Agent profile overlays.
        (
            "GET",
            "/agents/{kind}/profile",
            Some(&[
                "kind",
                "version",
                "active",
                "provenance",
                "created_at",
                "digest",
                "overlay",
            ]),
        ),
        (
            "GET",
            "/agents/{kind}/profile/versions",
            Some(&["kind", "active", "versions"]),
        ),
        (
            "GET",
            "/agents/{kind}/profile/versions/{version}",
            Some(&[
                "kind",
                "version",
                "active",
                "provenance",
                "created_at",
                "digest",
                "overlay",
            ]),
        ),
        (
            "GET",
            "/agents/{kind}/profile/diff",
            Some(&["kind", "a", "b", "changes"]),
        ),
        (
            "POST",
            "/agents/{kind}/profile/activate",
            Some(&["kind", "from", "to", "actor"]),
        ),
        (
            "POST",
            "/agents/{kind}/profile/rollback",
            Some(&["kind", "from", "to", "actor"]),
        ),
        (
            "GET",
            "/agents/{kind}/profile/policy",
            Some(&["kind", "revision", "custom", "policy"]),
        ),
        (
            "PUT",
            "/agents/{kind}/profile/policy",
            Some(&["kind", "revision", "custom", "policy", "actor", "changes"]),
        ),
        (
            "POST",
            "/agents/{kind}/profile/policy/reset",
            Some(&["kind", "revision", "custom", "policy", "actor", "changes"]),
        ),
        (
            "GET",
            "/agents/{kind}/profile/policy/changes",
            Some(&["kind", "changes"]),
        ),
        // Stored DAG versions (issue #3269).
        ("GET", "/stored-dags", Some(&["dags"])),
        (
            "POST",
            "/stored-dags/check",
            Some(&["name", "hash", "warnings", "document"]),
        ),
        (
            "POST",
            "/stored-dags",
            Some(&[
                "name",
                "hash",
                "stored",
                "warnings",
                "activation",
                "schedule",
            ]),
        ),
        (
            "GET",
            "/stored-dags/{name}",
            Some(&["name", "active", "versions"]),
        ),
        (
            "GET",
            "/stored-dags/{name}/versions/{hash}",
            Some(&[
                "name",
                "hash",
                "schema_version",
                "published_by",
                "published_at",
                "active",
                "document",
            ]),
        ),
        (
            "GET",
            "/stored-dags/{name}/activations",
            Some(&["name", "activations"]),
        ),
        (
            "POST",
            "/stored-dags/{name}/activate",
            Some(&[
                "name", "from", "to", "epoch", "changed", "actor", "schedule",
            ]),
        ),
        (
            "POST",
            "/stored-dags/{name}/rollback",
            Some(&[
                "name", "from", "to", "epoch", "changed", "actor", "schedule",
            ]),
        ),
        ("GET", "/admin/retention", None), // RetentionStatus (external model)
        ("POST", "/admin/retention/run-now", Some(&["ok"])),
        (
            "POST",
            "/admin/workflows/replay-canary",
            Some(&[
                "verdict",
                "sampled",
                "replay_succeeded",
                "replay_failed",
                "details",
                "summary_by_type",
                "truncated",
            ]),
        ),
        ("GET", "/admin/concurrency", None), // Vec<ConcurrencyKeyStats> (external model)
        (
            "GET",
            "/admin/usage",
            Some(&[
                "status",
                "from",
                "to",
                "group_by",
                "groups",
                "unavailable_shards",
            ]),
        ),
        ("GET", "/batches/pending", None),
        ("GET", "/admin/debounce", None), // Vec<PendingDebounceRecord> (external model)
        ("GET", "/admin/start-throttle", None), // Vec<ThrottleBacklogEntry> (declared baseline + effective/override state)
        (
            "GET",
            "/admin/quotas",
            Some(&[
                "quotas",
                "workflow_types",
                "override_source",
                "status",
                "unavailable_shards",
            ]),
        ),
        (
            "GET",
            "/admin/codec/rotation",
            Some(&[
                "active_key_id",
                "registered_key_ids",
                "shards",
                "rows_remaining_total",
                "status",
                "unavailable_shards",
            ]),
        ),
        // ── audit export ────────────────────────────────────
        (
            "GET",
            "/admin/audit-export",
            Some(&["sink_configured", "shards", "status", "unavailable_shards"]),
        ),
        (
            "POST",
            "/admin/audit-export/redrive",
            Some(&[
                "shard",
                "outcome",
                "from",
                "to",
                "recoverable_records",
                "already_purged_records",
                "window_truncated",
            ]),
        ),
        (
            "POST",
            "/admin/audit-export/decommission",
            Some(&["shard", "outcome"]),
        ),
        (
            "POST",
            "/admin/audit-export/reactivate",
            Some(&["shard", "outcome"]),
        ),
        ("GET", "/admin/rate-limits", None), // Vec<RateLimitBucketView> (declared baseline + effective/override state)
        ("POST", "/admin/rate-limits/{key}", Some(&["ok"])),
        // ── TTL'd runtime pacing overrides ───────────────────────
        //
        // Every route below returns the identical PacingOverrideResponse shape
        // on the happy 200 path; a partial-shard SET/CLEAR write instead
        // returns 207 with {"override": ..., "shard_errors": [...]}. The
        // read-only GET companion for the start-throttle override never
        // writes, so it never returns 207.
        (
            "POST",
            "/admin/rate-limits/{activity_name}/override",
            Some(&[
                "key",
                "declared_refill_rate",
                "declared_burst",
                "override_refill_rate",
                "override_burst",
                "override_active",
                "effective_refill_rate",
                "effective_burst",
                "expires_at",
            ]),
        ),
        (
            "DELETE",
            "/admin/rate-limits/{activity_name}/override",
            Some(&[
                "key",
                "declared_refill_rate",
                "declared_burst",
                "override_refill_rate",
                "override_burst",
                "override_active",
                "effective_refill_rate",
                "effective_burst",
                "expires_at",
            ]),
        ),
        (
            "POST",
            "/admin/start-throttle/{workflow_name}/override",
            Some(&[
                "key",
                "declared_refill_rate",
                "declared_burst",
                "override_refill_rate",
                "override_burst",
                "override_active",
                "effective_refill_rate",
                "effective_burst",
                "expires_at",
            ]),
        ),
        (
            "DELETE",
            "/admin/start-throttle/{workflow_name}/override",
            Some(&[
                "key",
                "declared_refill_rate",
                "declared_burst",
                "override_refill_rate",
                "override_burst",
                "override_active",
                "effective_refill_rate",
                "effective_burst",
                "expires_at",
            ]),
        ),
        // Read-only companion to the SET/DELETE routes above: surfaces an active override even when
        // the workflow has no current deferred-start backlog. Same PacingOverrideResponse shape.
        (
            "GET",
            "/admin/start-throttle/{workflow_name}/override",
            Some(&[
                "key",
                "declared_refill_rate",
                "declared_burst",
                "override_refill_rate",
                "override_burst",
                "override_active",
                "effective_refill_rate",
                "effective_burst",
                "expires_at",
            ]),
        ),
        ("GET", "/admin/circuits", None), // Vec<CircuitSnapshot> (external model)
        (
            "GET",
            "/admin/circuits/{activity_name}",
            Some(&[
                "activity_name",
                "state",
                "forced_open",
                "last_trip",
                "rolling_failure_count",
                "time_until_probe_secs",
                "failure_threshold",
                "window_secs",
                "cooldown_secs",
                "open_mode",
            ]),
        ),
        (
            "POST",
            "/admin/circuits/{activity_name}/force-open",
            Some(&[
                "activity_name",
                "state",
                "forced_open",
                "last_trip",
                "rolling_failure_count",
                "time_until_probe_secs",
                "failure_threshold",
                "window_secs",
                "cooldown_secs",
                "open_mode",
            ]),
        ),
        (
            "POST",
            "/admin/circuits/{activity_name}/force-close",
            Some(&[
                "activity_name",
                "state",
                "forced_open",
                "last_trip",
                "rolling_failure_count",
                "time_until_probe_secs",
                "failure_threshold",
                "window_secs",
                "cooldown_secs",
                "open_mode",
            ]),
        ),
        ("GET", "/admin/queues/scaling", None),
        // ── task-queue pause/resume ─────────────────────────
        (
            "GET",
            "/admin/queues/paused",
            Some(&["paused_queues", "status", "unavailable_shards"]),
        ),
        (
            "POST",
            "/admin/queues/{queue_name}/pause",
            Some(&[
                "ok",
                "status",
                "queue_name",
                "newly_paused",
                "reason",
                "paused_by",
                "paused_at",
                "scope_shard_id",
                "held_task_count",
                "provenance_uniform",
                "shards",
                "partial_failures",
            ]),
        ),
        (
            "POST",
            "/admin/queues/{queue_name}/resume",
            Some(&[
                "ok",
                "status",
                "queue_name",
                "newly_resumed",
                "released_task_count",
                "paused_duration_secs",
                "released_reason",
                "released_paused_by",
                "provenance_uniform",
                "shards",
                "partial_failures",
            ]),
        ),
        // ── fairness key weights ────────────────────────────
        (
            "GET",
            "/admin/queues/{queue_name}/fairness",
            Some(&[
                "queue_name",
                "weights",
                "weights_uniform",
                "state",
                "status",
                "unavailable_shards",
            ]),
        ),
        (
            "POST",
            "/admin/queues/{queue_name}/fairness/{fairness_key}",
            Some(&[
                "queue_name",
                "fairness_key",
                "weight",
                "updated_by",
                "updated_at",
                "ok",
                "status",
                "partial_failures",
            ]),
        ),
        (
            "DELETE",
            "/admin/queues/{queue_name}/fairness/{fairness_key}",
            Some(&[
                "ok",
                "status",
                "queue_name",
                "fairness_key",
                "cleared",
                "partial_failures",
            ]),
        ),
        // ── per-activity-type pause/resume ───────────────────
        (
            "GET",
            "/activities",
            Some(&["activities", "status", "unavailable_shards"]),
        ),
        (
            "GET",
            "/activities/{activity_name}",
            Some(&["activity", "status", "unavailable_shards"]),
        ),
        (
            "POST",
            "/activities/{activity_name}/pause",
            Some(&[
                "ok",
                "status",
                "activity_name",
                "newly_paused",
                "reason",
                "paused_by",
                "paused_at",
                "scope_shard_id",
                "held_task_count",
                "provenance_uniform",
                "shards",
                "partial_failures",
            ]),
        ),
        (
            "POST",
            "/activities/{activity_name}/resume",
            Some(&[
                "ok",
                "status",
                "activity_name",
                "newly_resumed",
                "released_task_count",
                "paused_duration_secs",
                "released_reason",
                "released_paused_by",
                "provenance_uniform",
                "shards",
                "partial_failures",
            ]),
        ),
        ("GET", "/admin/metrics", None),
        (
            "GET",
            "/admin/history/exports",
            Some(&[
                "status",
                "observed_at",
                "payload_policy",
                "filters",
                "exports",
                "failures",
                "shard_coverage",
            ]),
        ),
        (
            "GET",
            "/admin/history/export-sample",
            Some(&[
                "status",
                "observed_at",
                "payload_policy",
                "filters",
                "manifest",
                "exports",
                "failures",
                "shard_coverage",
            ]),
        ),
        (
            "GET",
            "/admin/external-handoffs",
            Some(&["status", "items", "shard_coverage"]),
        ),
        (
            "GET",
            "/admin/external-handoffs/{token}",
            Some(&["status", "item", "shard_coverage"]),
        ),
        // ── completion triggers ───────────────────────────────────────────────
        ("GET", "/admin/completion-triggers", None),
        (
            "POST",
            "/admin/completion-triggers",
            Some(&[
                "id",
                "source_workflow_name",
                "terminal_states",
                "target_workflow_name",
                "input_mapping",
                "queue_name",
                "is_static",
                "created_at",
                "updated_at",
                "condition",
            ]),
        ),
        // ── schedules ─────────────────────────────────────────────────────────
        ("GET", "/admin/schedules", None), // Vec<ScheduleEntry>
        (
            "GET",
            "/admin/schedules/{id}",
            Some(&[
                "id",
                "kind",
                "name",
                "schedule_expr",
                "is_paused",
                "paused_at",
                "paused_by",
                "pause_reason",
                "next_run_at",
                "last_run_at",
                "max_active_runs",
                "catchup",
                "last_backfill",
                "workflow_input",
                "catchup_policy_effective",
                "catchup_window_secs",
                "catchup_dropped_last_recovery",
                "last_catchup_at",
                "overdue",
                "overdue_by_secs",
                "execution_timeout_secs",
                "sla_secs",
            ]),
        ),
        (
            "POST",
            "/admin/schedules/workflow",
            Some(&[
                "id",
                "kind",
                "name",
                "schedule_expr",
                "is_paused",
                "paused_at",
                "paused_by",
                "pause_reason",
                "next_run_at",
                "last_run_at",
                "max_active_runs",
                "catchup",
                "last_backfill",
                "workflow_input",
                "catchup_policy_effective",
                "catchup_window_secs",
                "catchup_dropped_last_recovery",
                "last_catchup_at",
                "overdue",
                "overdue_by_secs",
                "execution_timeout_secs",
                "sla_secs",
            ]),
        ),
        (
            "PATCH",
            "/admin/schedules/{id}",
            Some(&[
                "id",
                "kind",
                "name",
                "schedule_expr",
                "is_paused",
                "paused_at",
                "paused_by",
                "pause_reason",
                "next_run_at",
                "last_run_at",
                "max_active_runs",
                "catchup",
                "last_backfill",
                "workflow_input",
                "catchup_policy_effective",
                "catchup_window_secs",
                "catchup_dropped_last_recovery",
                "last_catchup_at",
                "overdue",
                "overdue_by_secs",
                "execution_timeout_secs",
                "sla_secs",
            ]),
        ),
        ("POST", "/admin/schedules/{id}/pause", Some(&["ok"])),
        ("POST", "/admin/schedules/{id}/resume", Some(&["ok"])),
        (
            "POST",
            "/admin/schedules/{id}/backfill",
            Some(&[
                "status",
                "schedule_id",
                "kind",
                "name",
                "from",
                "to",
                "planned_timestamps",
                "total",
                "dispatched",
                "skipped",
                "failed",
                "skipped_reasons",
                "partial_shard_failures",
                "paused_schedule_warning",
            ]),
        ),
        (
            "POST",
            "/admin/schedules/{id}/trigger",
            Some(&["execution_id", "workflow_id", "triggered_at", "outcome"]),
        ),
        ("DELETE", "/admin/schedules/{id}", Some(&["ok"])),
        (
            "GET",
            "/admin/schedules/{id}/runs",
            Some(&[
                "schedule_id",
                "status",
                "next_run_at",
                "runs",
                "summary",
                "limit",
                "next_cursor",
                "shards",
            ]),
        ),
        (
            "GET",
            "/admin/schedules/{id}/preview",
            Some(&[
                "entries",
                "is_paused",
                "pause_reason",
                "from",
                "count_requested",
            ]),
        ),
        (
            "POST",
            "/admin/schedules/preview",
            Some(&[
                "entries",
                "is_paused",
                "pause_reason",
                "from",
                "count_requested",
            ]),
        ),
        (
            "GET",
            "/admin/schedules/herd",
            Some(&[
                "from",
                "until",
                "bucket_secs",
                "min_herd",
                "fires",
                "spot_count",
                "spots",
                "offenders",
                "unanchored",
                "inactive",
                "truncated",
                "status",
                "unavailable_shards",
            ]),
        ),
        // ── calendars ────────────────────────────────────────────
        ("GET", "/calendars", None), // Vec<CalendarSummary>
        (
            "GET",
            "/calendars/{name}",
            Some(&[
                "name",
                "description",
                "built_in",
                "created_at",
                "updated_at",
                "exclusion_dates",
            ]),
        ),
        (
            "POST",
            "/calendars",
            Some(&[
                "name",
                "description",
                "built_in",
                "created_at",
                "updated_at",
            ]),
        ),
        ("PUT", "/calendars/{name}", None),    // 204 No Content
        ("DELETE", "/calendars/{name}", None), // 204 No Content
        // ── audit ─────────────────────────────────────────────────────────────
        ("GET", "/admin/audit", None), // Vec<AuditRecord> (external model)
        // ── SSE execution event stream ───────────────────────────
        ("GET", "/executions/{exec_id}/events/stream", None), // text/event-stream
        ("GET", "/workflows/changes/stream", None),           // text/event-stream
        // ── build routing ────────────────────────────────────────
        (
            "GET",
            "/admin/build-routing",
            Some(&[
                "policies",
                "reachability",
                "diverged_queues",
                "shard_errors",
            ]),
        ),
        (
            "POST",
            "/admin/build-routing/policies",
            Some(&[
                "id",
                "queue_name",
                "build_id",
                "deployment_name",
                "created_at",
                "updated_at",
                "target_build_id",
                "ramp_percent",
            ]),
        ),
        (
            "GET",
            "/admin/build-routing/compat",
            Some(&["entries", "diverged_pairs", "shard_errors"]),
        ),
        (
            "POST",
            "/admin/build-routing/compat",
            Some(&["id", "build_id", "compatible_with", "declared_at"]),
        ),
        (
            "DELETE",
            "/admin/build-routing/compat/{build_id}/{compat_with}",
            Some(&["revoked"]),
        ),
        (
            "POST",
            "/admin/build-routing/retire",
            Some(&[
                "build_id",
                "safe_to_retire",
                "open_executions",
                "pending_tasks",
            ]),
        ),
        // ── percentage build ramp ─────────────────────────────────
        (
            "POST",
            "/admin/build-routing/ramp",
            Some(&[
                "id",
                "queue_name",
                "build_id",
                "deployment_name",
                "created_at",
                "updated_at",
                "target_build_id",
                "ramp_percent",
            ]),
        ),
        (
            "DELETE",
            "/admin/build-routing/ramp/{queue_name}",
            Some(&[
                "id",
                "queue_name",
                "build_id",
                "deployment_name",
                "created_at",
                "updated_at",
                "target_build_id",
                "ramp_percent",
            ]),
        ),
        // ── admission gates ──────────────────────────────────────
        (
            "GET",
            "/admin/gates",
            None, // array of AdmissionGate rows
        ),
        (
            "POST",
            "/admin/gates",
            Some(&[
                "id",
                "scope_kind",
                "scope_value",
                "reason",
                "created_at",
                "expires_at",
            ]),
        ),
        ("DELETE", "/admin/gates/{id}", Some(&["lifted"])),
        // ── scoped API tokens ────────────────────────────────────
        (
            "GET",
            "/admin/tokens",
            None, // array of TokenView (metadata-only) rows
        ),
        (
            "POST",
            "/admin/tokens",
            Some(&[
                "id",
                "name",
                "scope",
                "created_at",
                "expires_at",
                "last_used_at",
                "revoked_at",
                "secret",
                "tenant",
            ]),
        ),
        ("DELETE", "/admin/tokens/{id}", Some(&["revoked"])),
        (
            "GET",
            "/admin/queues/{queue_name}/eligibility",
            Some(&[
                "queue_name",
                "pending_count",
                "oldest_pending_age_secs",
                "required_build_ids",
                "eligible_workers",
                "ineligible_workers",
                "summary",
                "shards",
                "shard_errors",
            ]),
        ),
        (
            "GET",
            "/admin/tasks/{id}/eligibility",
            Some(&[
                "task_id",
                "queue_name",
                "pending_count",
                "oldest_pending_age_secs",
                "required_build_id",
                "assigned_shard",
                "concurrency_key",
                "eligible_workers",
                "ineligible_workers",
                "summary",
            ]),
        ),
    ]
}
