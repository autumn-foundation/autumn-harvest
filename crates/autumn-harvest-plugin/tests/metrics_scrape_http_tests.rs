//! No-database HTTP tests for the built-in Prometheus scrape endpoint
//! (issue #355).
//!
//! `HarvestPlugin::with_metrics_scrape()` registers a `HarvestMetricsRecorder`
//! as both the engine's `MetricsRecorder` and an autumn-web `MetricsSource`
//! feeding the shared `/actuator/prometheus` endpoint. That registration
//! happens synchronously inside `Plugin::build` -- only the `on_startup`
//! hook that installs the live Harvest runtime needs Postgres.
//!
//! NOTE: `TestApp::plugin(HarvestPlugin)` does not work here, as in
//! `mcp_tools_http_tests.rs`. `TestApp` replays plugin startup hooks, and
//! `start_harvest_runtime` requires a live Postgres. This suite reproduces
//! the metrics-source-registration half of `HarvestPlugin::build` through a
//! tiny local `Plugin`. So the real autumn-web rendering pipeline (HELP/TYPE
//! lines, label sorting/escaping, dedup-by-family-name) runs end to end
//! without a database. The runnable example `examples/metrics_scrape_quickstart.rs`
//! covers the full plugin-wired flow, where a live workflow run drives the
//! same recorder through `HarvestBuilder::telemetry`.

#![cfg(feature = "metrics")]

use std::sync::Arc;

use autumn_harvest::telemetry::{ActivityStatus, MetricsRecorder, SlotType, WorkflowStatus};
use autumn_harvest_plugin::metrics_scrape::HarvestMetricsRecorder;
use autumn_web::app::AppBuilder;
use autumn_web::plugin::Plugin;
use autumn_web::test::{TestApp, TestClient};

/// Mirrors the metrics-source-registration half of `HarvestPlugin::build`
/// without the DB-dependent `on_startup`/`nest` wiring.
struct MetricsScrapeTestPlugin(HarvestMetricsRecorder);

impl Plugin for MetricsScrapeTestPlugin {
    fn build(self, app: AppBuilder) -> AppBuilder {
        app.metrics_source("harvest", Arc::new(self.0))
    }
}

async fn scrape(client: &TestClient) -> String {
    let resp = client.get("/actuator/prometheus").send().await;
    resp.assert_ok();
    resp.text()
}

#[tokio::test]
async fn scrape_endpoint_renders_all_catalogue_metrics_after_recording() {
    let recorder = HarvestMetricsRecorder::new();
    recorder.record_workflow_started("onboarding", "default");
    recorder.record_workflow_completed("onboarding", "default", 1.5, WorkflowStatus::Completed);
    recorder.record_activity_completed(
        "send_email",
        "email-workers",
        0.25,
        ActivityStatus::Completed,
    );
    recorder.record_timer_started(30.0);
    recorder.record_queue_depth("default", 3);
    recorder.record_queue_paused("default", true);
    recorder.record_dlq_entries(0, 2);
    recorder.record_schedule_run("cron", "nightly_report");
    recorder.record_schedule_skipped("cron", "nightly_report", "overlap");
    recorder.record_retention_tick(0, 100, 42, 0.5);
    // Issue #737: the retention deletion counter is now labeled by workflow type
    // and emitted via record_retention_deleted (record_retention_tick no longer
    // emits it, to avoid double-count).
    recorder.record_retention_deleted("onboarding", 42);
    recorder.record_workflow_sla_breach("onboarding", "default");
    // These four back the engine's own is_enabled()-gated background
    // samplers (queue depth/DLQ depth samplers' oldest-age query, the
    // stranded-work scanner, the worker-slot sampler). They exist so that
    // already-paid-for sampler work is not silently discarded once
    // .with_metrics_scrape() flips is_enabled() to true.
    recorder.record_queue_oldest_pending_age("default", 12.5);
    recorder.record_worker_slots(SlotType::Workflow, 3, 7);
    recorder.record_worker_slot_target(SlotType::Activity, 10);
    recorder.record_shard_stranded_pending(2, 9);

    let client = TestApp::new()
        .plugin(MetricsScrapeTestPlugin(recorder))
        .build();
    let body = scrape(&client).await;

    // The nine ADR-0001 §7 catalogue metrics (issue #355 AC2), plus the four
    // sampler-adjacent metrics above. Duration histograms render as
    // `_count`/`_sum` counter pairs since `autumn_web::actuator::MetricKind`
    // has no histogram variant.
    for expected in [
        "# TYPE harvest_workflow_started_total counter",
        "harvest_workflow_started_total{queue=\"default\",workflow=\"onboarding\"} 1",
        "# TYPE harvest_workflow_duration_count counter",
        "harvest_workflow_duration_count{build_id=\"none\",queue=\"default\",status=\"completed\",workflow=\"onboarding\"} 1",
        "# TYPE harvest_workflow_duration_sum counter",
        "harvest_workflow_duration_sum{build_id=\"none\",queue=\"default\",status=\"completed\",workflow=\"onboarding\"} 1.5",
        "# TYPE harvest_activity_duration_count counter",
        "harvest_activity_duration_count{activity=\"send_email\",build_id=\"none\",queue=\"email-workers\",status=\"completed\"} 1",
        "# TYPE harvest_activity_duration_sum counter",
        "harvest_activity_duration_sum{activity=\"send_email\",build_id=\"none\",queue=\"email-workers\",status=\"completed\"} 0.25",
        "# TYPE harvest_timer_started_total counter",
        "harvest_timer_started_total 1",
        "# TYPE harvest_queue_depth gauge",
        "harvest_queue_depth{queue=\"default\"} 3",
        "# TYPE harvest_queue_paused gauge",
        "harvest_queue_paused{queue=\"default\"} 1",
        "# TYPE harvest_dlq_entries gauge",
        "harvest_dlq_entries{shard=\"0\"} 2",
        "# TYPE harvest_schedule_runs_total counter",
        "harvest_schedule_runs_total{kind=\"cron\",name=\"nightly_report\"} 1",
        "# TYPE harvest_schedule_skipped_total counter",
        "harvest_schedule_skipped_total{kind=\"cron\",name=\"nightly_report\",reason=\"overlap\"} 1",
        "# TYPE harvest_retention_deleted_total counter",
        "harvest_retention_deleted_total{workflow=\"onboarding\"} 42",
        "# TYPE harvest_workflow_sla_breached_total counter",
        "harvest_workflow_sla_breached_total{queue=\"default\",workflow=\"onboarding\"} 1",
        "# TYPE harvest_queue_oldest_pending_age gauge",
        "harvest_queue_oldest_pending_age{queue=\"default\"} 12.5",
        "# TYPE harvest_worker_slots_in_use gauge",
        "harvest_worker_slots_in_use{slot_type=\"workflow\"} 3",
        "# TYPE harvest_worker_slots_available gauge",
        "harvest_worker_slots_available{slot_type=\"workflow\"} 7",
        "# TYPE harvest_worker_slot_target gauge",
        "harvest_worker_slot_target{slot_type=\"activity\"} 10",
        "# TYPE harvest_shard_stranded_pending gauge",
        "harvest_shard_stranded_pending{shard=\"2\"} 9",
    ] {
        assert!(body.contains(expected), "missing `{expected}` in:\n{body}");
    }

    // Cardinality rule (issue #355 AC2): no execution.id label ever appears.
    // The `MetricsRecorder` methods never accept one, so this also guards
    // against a future accidental addition.
    assert!(
        !body.contains("execution.id") && !body.contains("execution_id"),
        "execution.id leaked into scrape:\n{body}"
    );

    // Harvest's samples coexist with the app's own built-in families on the
    // one shared endpoint (issue #355).
    assert!(body.contains("autumn_http_requests_total"));
}

#[tokio::test]
async fn scrape_endpoint_omits_harvest_families_when_metrics_source_not_registered() {
    // No plugin, no `metrics_source` registration -- mirrors an app that
    // never calls `HarvestPlugin::with_metrics_scrape()`. `/actuator/prometheus`
    // still exists (it is the app's own endpoint, always mounted by
    // default) but carries no `harvest_*` family. The unused aggregator
    // costs nothing at runtime (issue #355 AC3/AC8).
    let client = TestApp::new().build();
    let body = scrape(&client).await;
    assert!(
        !body.contains("harvest_"),
        "unexpected harvest_* family with no HarvestMetricsRecorder registered:\n{body}"
    );
    assert!(body.contains("autumn_http_requests_total"));
}

#[tokio::test]
async fn no_family_emitted_for_a_metric_that_was_never_recorded() {
    // A cold aggregator contributes zero families. There is no way to
    // synthesize a meaningful zero-value default for a labeled series
    // before its label values are known (see `metrics_scrape.rs` module
    // docs).
    let client = TestApp::new()
        .plugin(MetricsScrapeTestPlugin(HarvestMetricsRecorder::new()))
        .build();
    let body = scrape(&client).await;
    assert!(!body.contains("harvest_workflow_started_total"));
    assert!(!body.contains("harvest_queue_depth"));
}
