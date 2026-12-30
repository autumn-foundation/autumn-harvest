# Getting Started with Autumn Harvest

This is the long-form companion to [`examples/quickstart`](../../examples/quickstart). The
quickstart gets a single workflow running in five minutes; this guide walks
through the rest of the surface — activities, retries, durable timers, signals,
child workflows, idempotency, and the management API — by growing one example
into something that resembles a real service.

By the end you'll have:

- A running Autumn web app with the Harvest plugin mounted at `/api/harvest`.
- One workflow that orchestrates two activities, a 30-second timer, and a
  `payment_captured` signal handoff.
- A child workflow for invoice generation.
- Idempotent downstream calls via `ctx.idempotency_key()`.
- The dashboard, preflight, and `harvest` CLI wired up against your local
  service.

Stop at any chapter — each one ends in a runnable state.

> **Prerequisites**
> - Stable Rust toolchain (`rustup default stable`)
> - Docker (for Postgres via the example's `compose.yaml`)
> - `jq` (optional, used in the curl examples)
> - The `harvest` CLI (optional, used from Chapter 4 on):
>   `cargo install autumn-harvest-cli --locked`. See
>   [Install the `harvest` CLI](10-operations.md#install-the-harvest-cli).

## Chapters

1. [Project skeleton](01-project-skeleton.md) — Cargo deps, plugin mount, dev profile migrations.
2. [Your first workflow and activity](02-first-workflow.md) — `#[workflow]`, `#[activity]`, the attribute reference.
3. [Durable timers](03-durable-timers.md) — `ctx.timer()` and the kill-and-restart durability demo.
4. [Signals](04-signals.md) — `wait_for_signal` for human / webhook / cross-system handoffs.
5. [Child workflows](05-child-workflows.md) — composing orchestrations with `spawn_child_workflow_raw`.
6. [Idempotency](06-idempotency.md) — `ctx.idempotency_key()` and subkeys for at-least-once safety.
7. [Reliability knobs](07-reliability-knobs.md) — retries, concurrency caps, local activities, queues, versioning, search attributes.
8. [DAGs and schedules](08-dags-and-schedules.md) — `#[dag]`, `DagBuilder`, trigger rules, cron schedules, manual triggers, offline lint/sim/profile.
9. [Worker routing and capabilities](09-worker-routing.md) — Queue name partitioning, Build-ID compatibility, and capability labels.
10. [Operating the service](10-operations.md) — preflight, dashboard, CLI, DLQ, worker drain, reuse policies.
11. [Testing your workflow code](11-testing.md) — unit tests and `WorkflowReplayer` regression coverage.
12. [Inbound webhooks](12-webhooks.md) — `#[webhook]`, `[security.webhooks]` verification, idempotent dispatch.
13. [Broker connectors](13-broker-connectors.md) — Kafka and SQS topics/queues as workflow triggers: idempotent redelivery, ack ordering, poison isolation, backpressure.

> **Not on autumn-web?** Every chapter above mounts `HarvestPlugin` on an
> autumn-web app. If your service runs on plain Axum, take the fork:
> [The first workflow on plain Axum](standalone-axum.md) runs the Chapter 2
> workflow with `HarvestEmbedding`. Then continue at Chapter 3. The fork lists
> the chapters that differ.

Start with [Chapter 1 →](01-project-skeleton.md)

## Where to go next

- **Activities reference.** [`activities.md`](activities.md) covers
  heartbeating, cooperative cancellation, and activity interceptors — beyond
  what Chapter 2 introduces.
- **Streaming progress.** [`streaming-progress.md`](../streaming-progress.md)
  — `ctx.publish_progress` for an ephemeral, best-effort live-output side
  channel (an AI agent streaming tokens, a long import's per-item progress)
  without standing up an external message bus.
- **Disaster recovery.** [`cross-region-dr.md`](../cross-region-dr.md) — per-shard
  cross-region replication, a fencing mechanism, a measured RPO, and the
  operator-initiated failover runbook.
- **Upgrading.** [`upgrading/0.12.0.md`](../upgrading/0.12.0.md) is the
  current 0.11.0 → 0.12.0 upgrade guide — the `autumn-web` 0.12 bump,
  post-quantum key exchange on outbound and inbound TLS, the batch claim on
  by default, the move of the crates under `crates/`, the agent answer
  routes, the index migrations and the fleet rules for the new features.
  [`upgrading/0.11.0.md`](../upgrading/0.11.0.md) covers the previous
  0.10.0 → 0.11.0 hop: the `autumn-web` 0.11 bump, Harvest runtimes as
  Autumn background tasks, the move from `chrono` to `jiff`, the table,
  index and trigger migrations and the fleet rules for the 0.11.0 features.
  [`upgrading/0.10.0.md`](../upgrading/0.10.0.md) covers the
  previous 0.9.0 → 0.10.0 hop: the `autumn-web` 0.10 bump, MSRV 1.97, the
  process-role defaults for `web` replicas, seven table and column migrations
  and the fleet rules for the 0.10.0 features.
  [`upgrading/0.9.0.md`](../upgrading/0.9.0.md) covers the previous
  0.8.0 → 0.9.0 hop: the `schemars` 1.x bump, the split Diesel tables, four
  index and table migrations and the fleet rules for the 0.9.0 agent
  features. [`upgrading/0.8.0.md`](../upgrading/0.8.0.md) covers the
  previous 0.7.0 → 0.8.0 hop: the `autumn-web` 0.9 bump, the `prod`
  profile's strict config check and the 0.8.0 runtime defaults.
  [`upgrading/0.7.0.md`](../upgrading/0.7.0.md) covers the
  0.6.0 → 0.7.0 hop: the `autumn-web` 0.8 bump, fail-closed mutations and the
  0.7.0 runtime defaults. [`upgrading/0.6.0.md`](../upgrading/0.6.0.md) covers
  the 0.5.0 → 0.6.0 hop: the `autumn-web` 0.7 bump and the move to
  Autumn-owned plugin migrations.
- **Reference example.** [`examples/billing-autumn-web/`](../../examples/billing-autumn-web/)
  is a full subscription-checkout integration: outbox → workflow start, saga
  compensation, child workflow, version gate, signal handoff, and a scheduled
  reconciliation DAG.
- **Embedding on plain Axum.** [`embedding.md`](../embedding.md) is the
  reference for the path without `HarvestPlugin`: auth, metrics, webhooks,
  shutdown, and multi-shard. [`examples/standalone-runner/`](../../examples/standalone-runner/)
  is a larger example of that path. Its `Cargo.toml` names no `autumn-web`.
- **Embedded SQLite backend.** [`sqlite-backend.md`](../sqlite-backend.md) is a
  task-oriented guide to `autumn-harvest-sqlite`, a single-writer, no-server
  persistence backend for edge / local-first / single-server deployments (its
  runnable examples live in
  [`crates/autumn-harvest-sqlite/examples/`](../../crates/autumn-harvest-sqlite/examples/)).
- **HarvestPlugin on SQLite.** [`sqlite-plugin.md`](../sqlite-plugin.md) runs
  `HarvestPlugin` in an Autumn app on the SQLite lane, with the `sqlite`
  feature of `autumn-harvest-plugin`: the management API, auth, the outbox,
  schedules, retention, split mode and per-tenant Harvest files. It lists
  what the SQLite backend still refuses.
- **Process roles.** [`process-roles.md`](../operations/process-roles.md)
  explains which Harvest runtimes a `web`, `worker` or `combined` replica
  runs, and how `[harvest.worker] queues` narrows a worker.
- **Run-default overrides.**
  [`run-default-overrides.md`](../operations/run-default-overrides.md)
  changes the timeouts, chain cap, concurrency limit, quota caps and retry
  policy of a workflow type at runtime.
- **Activity default overrides.**
  [`activity-default-overrides.md`](../operations/activity-default-overrides.md)
  changes the retry policy, the timeouts and the cap of an activity type at
  runtime.
- **Batch claim.** [`claim-batch.md`](../operations/claim-batch.md) lets
  one claim statement take up to 2, 4 or 8 task rows. It is on by default.
  `with_claim_batch_max(1)` turns it off.
- **Lean claim.** [`claim-lean.md`](../operations/claim-lean.md) puts a
  smaller claim statement in front of a claim of one row. It is on by
  default. A batch claim sends no lean statement.
- **Eager activity start.**
  [`eager-activity-start.md`](../operations/eager-activity-start.md) starts
  an activity on the worker that schedules it, with no claim. It is on by
  default. `with_eager_activity_start(false)` turns it off.
- **Pre-deploy analyses.**
  [`dag-and-retry-analyses.md`](../dag-and-retry-analyses.md) checks DAG
  slack, retry envelopes, retry storms, throttle waits, run shapes and
  schedule herds before a deploy, with no database.
- **Cost-aware deferral.** [`cost-deferral.md`](../cost-deferral.md) holds
  named activity types while the autumn-web cost signal is high.
- **Runbooks.**
  [`audit-trail.md`](../runbooks/audit-trail.md),
  [`external-activity-handoffs.md`](../runbooks/external-activity-handoffs.md),
  [`replay-fixture-export.md`](../runbooks/replay-fixture-export.md),
  [`version-gate-retirement.md`](../runbooks/version-gate-retirement.md).
- **Telemetry.** [`telemetry.md`](../telemetry.md) covers the OpenTelemetry
  surface and the `metrics-rs` adapter recipe.
- **Workflow logs.** [`workflow-logs.md`](../workflow-logs.md) is the opt-in
  durable per-execution sink for `ctx.log_*` lines — read a run's own output
  from one API call, CLI command, or Vantage panel instead of correlating by
  `execution_id` in a log aggregator.
- **Performance.** [`performance.md`](../performance.md) publishes measured
  task-claim and enqueue baselines, attributes cost to five representative
  claim-path predicates (the others are evaluated on every claim but left on
  their cheapest null/empty path, so they are not measured — the page names
  them), and explains the CI-gated budget — read it before deciding whether a
  deep backlog means you need another shard.
- **Search attributes.** [`search-attributes.md`](../search-attributes.md)
  explains how to index workflows for filtered queries.
- **Architecture.**
  [`autumn-workflow-architecture.md`](../autumn-workflow-architecture.md) and the
  [ADRs](../adr/) document the design decisions behind the engine.
- **Comparison.** [`comparison.md`](../comparison.md) positions harvest against
  Temporal, DBOS, Inngest, Hatchet, and Restate — every harvest claim linked to
  shipped evidence, with an honest section on where harvest is behind.
- **Migrating from Temporal.** [`migrating-from-temporal.md`](../migrating-from-temporal.md)
  is a concept map, a workflow-porting checklist, and a dual-run cutover
  playbook, with a worked side-by-side example.
