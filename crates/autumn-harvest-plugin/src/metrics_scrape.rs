//! Built-in Prometheus scrape endpoint for `HarvestPlugin` (issue #355).
//!
//! [`HarvestMetricsRecorder`] is an in-process aggregator. It implements
//! `autumn_harvest::telemetry::MetricsRecorder`, so the core engine records
//! samples into it. It also implements `autumn_web::actuator::MetricsSource`,
//! so the shared `/actuator/prometheus` endpoint renders those samples. They
//! appear beside the app's own `autumn_http_*` families and other plugin
//! metrics. [`HarvestMetricsRecorder::render_prometheus`] (issue #1611)
//! renders the same state directly for a standalone embedder with no
//! `autumn_web::actuator` endpoint. See `examples/standalone-runner`.
//!
//! This does **not** touch the global `metrics`-crate registry, unlike the
//! `metrics-rs` adapter in `docs/telemetry.md`. So nothing double-registers,
//! and no new dependency comes in. `HarvestPlugin::with_metrics_scrape()`
//! wires one shared instance into both the core
//! `HarvestBuilder::telemetry(..)` slot and
//! `AppBuilder::metrics_source("harvest", ..)`.
//!
//! This aggregates the nine ADR-0001 §7 catalogue metrics named in issue
//! #355. It also aggregates `harvest.queue.oldest_pending_age`,
//! `harvest.worker.slots_*`, `harvest.shard.stranded_pending` and
//! `harvest.schedule.overdue` (issue #696). The engine's background samplers
//! already compute these under the `MetricsRecorder::is_enabled()` gate.
//! `HarvestMetricsRecorder::is_enabled` reports `true`, so the nine required
//! metrics are sampled. Without these overrides, the sampler queries would
//! still run on every tick and their results would be discarded.
//!
//! It also aggregates the four broker-connector families (issue #944). They
//! are not sampler-adjacent, but shipped dashboard panels read them. With the
//! no-op default, a dropped metric would look like an idle consumer. It also
//! aggregates `harvest.api.rate_limited` from the plugin's API rate limiter
//! (issue #1827). It also aggregates `harvest.build.ramp_aborted` from the
//! build ramp guard (issue #1814), and `harvest.tls.key_exchange` from the
//! dispatch sampler (issue #2920). It also aggregates
//! `harvest.workflow.sla_breached`, which the SLA breach scanner records once
//! per breached run. It also aggregates `harvest.activity.eager_start`, the
//! one signal that shows if activities start with their decision.
//!
//! Every other `MetricsRecorder` method keeps the trait's no-op default. This
//! endpoint does **not** back the full starter alert pack in `docs/alerts/`.
//! An embedder who needs the full metric surface or OTLP export uses the
//! `metrics-rs` adapter. Examples are `harvest.workflow.terminal`,
//! `harvest.activity.attempts`/`.retries` and `harvest.schedule.fire_attempts`.
//!
//! A `MetricFamily` is only emitted once at least one sample has been
//! recorded for it. A labeled series has no meaningful zero-value default
//! before its label values are known.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use autumn_harvest::telemetry::{
    ActivityStatus, BUILD_ID_LABEL_NONE, ClaimKind, ConnectorOutcome, DB_OP_TAKE, DbOp,
    METRIC_LABEL_ACTIVITY, METRIC_LABEL_BUILD_ID, METRIC_LABEL_CLASS, METRIC_LABEL_CLIENT_KIND,
    METRIC_LABEL_DIMENSION, METRIC_LABEL_KIND, METRIC_LABEL_NAME, METRIC_LABEL_OP,
    METRIC_LABEL_OUTCOME, METRIC_LABEL_PHASE, METRIC_LABEL_QUEUE, METRIC_LABEL_REASON,
    METRIC_LABEL_ROUTE_CLASS, METRIC_LABEL_SHARD, METRIC_LABEL_SLOT_TYPE, METRIC_LABEL_SOURCE,
    METRIC_LABEL_STATUS, METRIC_LABEL_WORKFLOW, MetricsRecorder, PersistPhase, PoisonReason,
    SlotType, WorkflowStatus,
};
use autumn_harvest::worker_outlier::OutlierDimension;
use autumn_web::actuator::{MetricFamily, MetricKind, MetricSample, MetricsSource};

/// Label values keyed to a stable position.
///
/// The caller supplies label *names* at render time
/// (see [`push_counter`]/[`push_gauge`]/[`push_histogram`]). That works
/// because every call site records labels in the same declared order.
type LabelValues = Vec<String>;

#[derive(Default)]
struct Counter(RwLock<HashMap<LabelValues, u64>>);

impl Counter {
    fn incr(&self, labels: LabelValues, delta: u64) {
        let mut map = self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *map.entry(labels).or_insert(0) += delta;
    }

    /// Store a running total that the caller keeps, such as a
    /// `pq_tls::kx_stats` reading.
    fn set_total(&self, labels: LabelValues, total: u64) {
        let mut map = self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.insert(labels, total);
    }

    fn snapshot(&self) -> Vec<(LabelValues, u64)> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    }
}

#[derive(Default)]
struct Gauge(RwLock<HashMap<LabelValues, f64>>);

impl Gauge {
    fn set(&self, labels: LabelValues, value: f64) {
        let mut map = self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.insert(labels, value);
    }

    fn snapshot(&self) -> Vec<(LabelValues, f64)> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    }
}

/// `(count, sum)` per label combination, a histogram without buckets.
///
/// `autumn_web::actuator::MetricKind` has no `Histogram` variant. So a
/// duration metric renders as a `_count` and a `_sum` counter pair. A caller
/// can chart an average via `rate(x_sum[5m]) / rate(x_count[5m])`. Bucketed
/// histograms need the `metrics-rs` adapter in `docs/telemetry.md`.
#[derive(Default)]
struct Histogram(RwLock<HashMap<LabelValues, (u64, f64)>>);

impl Histogram {
    // The write guard is held only for the two-statement bump below (bounded,
    // uncontended in-process work). The lint's general "hold locks briefly"
    // advice does not apply cleanly to `HashMap::entry`'s borrow shape here.
    #[allow(clippy::significant_drop_tightening)]
    fn observe(&self, labels: LabelValues, value: f64) {
        let mut map = self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = map.entry(labels).or_insert((0, 0.0));
        entry.0 += 1;
        entry.1 += value;
    }

    fn snapshot(&self) -> Vec<(LabelValues, (u64, f64))> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    }
}

#[derive(Default)]
struct Inner {
    workflow_started: Counter,
    workflow_sla_breached: Counter,
    activity_eager_start: Counter,
    workflow_duration: Histogram,
    activity_duration: Histogram,
    timer_started: Counter,
    queue_depth: Gauge,
    // The starter alert `harvest_queue_backlog_growth` leaves a paused queue
    // out at the depth cap by this gauge (issue #2356).
    queue_paused: Gauge,
    // One unlabeled sample: 1 while a cost signal holds deferrable activity
    // types (autumn#1720).
    cost_hold: Gauge,
    dlq_entries: Gauge,
    schedule_runs: Counter,
    schedule_skipped: Counter,
    retention_deleted: Counter,
    // The engine's is_enabled()-gated samplers already compute these. They
    // are the queue-depth oldest-age query, the stranded-work scanner and the
    // worker-slot sampler. `.with_metrics_scrape()` makes `is_enabled()` true,
    // so those samplers run anyway. These fields keep their results as series.
    queue_oldest_pending_age: Gauge,
    worker_slots_in_use: Gauge,
    worker_slots_available: Gauge,
    worker_slot_target: Gauge,
    shard_stranded_pending: Gauge,
    // Issue #961: the undrained-shard alert on
    // `harvest.shard.stranded_pending` reads this counter. It tells "no
    // poller at all" from "poller present but backlogged". Without it, the
    // built-in endpoint renders the gauge but not this discriminator.
    shard_dispatched: Counter,
    // Issue #696: the overdue-schedule sampler runs under the same
    // is_enabled() gate. The built-in scrape path, not only the metrics-rs
    // adapter, exposes its `harvest_schedule_overdue` gauge.
    schedule_overdue: Gauge,
    // Broker connectors (issue #944). The connector receive loop emits these,
    // not a sampler. This recorder is hand-maintained per metric. With the
    // trait no-op, `.with_metrics_scrape()` would discard every connector
    // sample. An idle consumer and a dropped metric would then look identical.
    connector_received: Counter,
    connector_dispatched: Counter,
    connector_poisoned: Counter,
    connector_lag: Gauge,
    // Issue #1429: the dispatch background publisher's dropped-hint counter
    // already exists (`dispatch::dropped_hints()`); without an override here
    // it stays invisible to the built-in scrape endpoint.
    dispatch_dropped_hints: Gauge,
    // Issue #1796: the post-commit notify path exposes two in-process
    // readings. Without an override here, the built-in scrape endpoint
    // discards both of them.
    notify_send_failures: Gauge,
    notify_queue_usage: Gauge,
    // The slot sampler sets the estimated heap bytes of the workflow cache.
    // The starter dashboard reads this gauge.
    workflow_cache_bytes: Gauge,
    // Issue #2920: the sampler sets the TLS key exchange totals here.
    tls_key_exchange: Counter,
    // Issue #1815: the DB-pool sampler runs under the same is_enabled() gate,
    // so its gauges render here too. The poller, outlier and duration
    // readings back the shipped saturation panels.
    db_pool_in_use: Gauge,
    db_pool_idle: Gauge,
    db_pool_wait: Histogram,
    db_query_duration: Histogram,
    // Issue #2248: claim samples keep their kind. They render in the
    // `harvest_db_query_duration` family as `op="claim"` with a `kind` label.
    db_claim_duration: Histogram,
    // Issue #2255: owner takes render as `op="take"` with a `kind` label.
    db_take_duration: Histogram,
    db_persist_phase: Histogram,
    worker_pollers: Gauge,
    worker_outlier: Gauge,
    // Issue #1827: the plugin's own API rate limiter records here.
    api_rate_limited: Counter,
    // Issue #1814: the ramp guard records each automatic abort here. The
    // starter dashboard reads it on the built-in scrape path.
    build_ramp_aborted: Counter,
}

/// In-process aggregator for the built-in Prometheus scrape endpoint
/// (issue #355).
///
/// The module docs list the covered metrics. `MetricsRecorder` is the
/// recording side, installed via `HarvestBuilder::telemetry`. `MetricsSource`
/// is the rendering side, registered via `AppBuilder::metrics_source`. Both
/// share one `Arc<Inner>`, so `.clone()` is cheap and every clone observes
/// the same state.
#[derive(Clone, Default)]
pub struct HarvestMetricsRecorder(Arc<Inner>);

impl HarvestMetricsRecorder {
    /// Create an empty aggregator.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Render the current aggregated state as Prometheus text exposition
    /// format (issue #1611).
    ///
    /// `MetricsSource::collect` below is the only place that walks `Inner`
    /// into `MetricFamily` values. This method renders exactly that output.
    /// A standalone embedder with no `autumn_web::actuator` endpoint to
    /// mount sees the same series the plugin path's `/actuator/prometheus`
    /// serves. Serving it needs one route:
    ///
    /// ```rust
    /// use autumn_harvest_plugin::metrics_scrape::HarvestMetricsRecorder;
    ///
    /// let recorder = HarvestMetricsRecorder::new();
    /// let text = recorder.render_prometheus();
    /// assert!(text.is_empty()); // nothing recorded yet
    /// ```
    ///
    /// mounted on a bare Axum router as
    /// `.route("/metrics", get(move || { let r = recorder.clone(); async move { r.render_prometheus() } }))`.
    #[must_use]
    pub fn render_prometheus(&self) -> String {
        use std::fmt::Write as _;

        let mut out = String::new();
        for family in MetricsSource::collect(self) {
            let kind = match family.kind {
                MetricKind::Counter => "counter",
                MetricKind::Gauge => "gauge",
            };
            let _ = writeln!(
                out,
                "# HELP {} {}",
                family.name,
                escape_help_text(&family.help)
            );
            let _ = writeln!(out, "# TYPE {} {kind}", family.name);
            for sample in &family.samples {
                let value = format_sample_value(sample.value);
                if sample.labels.is_empty() {
                    let _ = writeln!(out, "{} {value}", family.name);
                } else {
                    let labels = sample
                        .labels
                        .iter()
                        .map(|(k, v)| format!("{k}=\"{}\"", escape_label_value(v)))
                        .collect::<Vec<_>>()
                        .join(",");
                    let _ = writeln!(out, "{}{{{labels}}} {value}", family.name);
                }
            }
        }
        out
    }
}

/// Prometheus text format escaping for a `# HELP` line: backslash and
/// newline only (a HELP string is not quoted, so `"` needs no escaping).
fn escape_help_text(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\n', "\\n")
}

/// Prometheus text format escaping for a quoted label value: backslash,
/// double-quote, and newline.
fn escape_label_value(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Format a sample value per Prometheus text format. `f64::to_string()`
/// renders infinities and NaN in a shape the exposition format rejects.
/// The plugin path's own `/actuator/prometheus` renderer special-cases
/// them the same way, so this stays consistent with it.
fn format_sample_value(v: f64) -> String {
    if v == f64::INFINITY {
        "+Inf".to_owned()
    } else if v == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else if v.is_nan() {
        "NaN".to_owned()
    } else {
        v.to_string()
    }
}

impl MetricsRecorder for HarvestMetricsRecorder {
    // The engine's is_enabled()-gated samplers run only when this is `true`.
    // They cover queue depth, DLQ depth, worker slots and stranded work. The
    // nine required catalogue metrics come from them. Each metric they compute
    // is implemented below, so none of that gated work goes to waste.
    fn is_enabled(&self) -> bool {
        true
    }

    /// Clones share one `Inner`, so they feed one sink (issue #1815).
    fn sink_key(&self) -> Option<usize> {
        Some(Arc::as_ptr(&self.0) as usize)
    }

    fn record_workflow_sla_breach(&self, workflow_name: &str, queue: &str) {
        self.0
            .workflow_sla_breached
            .incr(vec![workflow_name.to_owned(), queue.to_owned()], 1);
    }

    fn record_activity_eager_start(&self, outcome: &'static str) {
        self.0
            .activity_eager_start
            .incr(vec![outcome.to_owned()], 1);
    }

    fn record_workflow_started(&self, workflow_name: &str, queue: &str) {
        self.0
            .workflow_started
            .incr(vec![workflow_name.to_owned(), queue.to_owned()], 1);
    }

    // Issue #1814: both duration families always carry `build_id`. A call
    // with no build reports `none`, so every sample has the same label set.
    fn record_workflow_completed(
        &self,
        workflow_name: &str,
        queue: &str,
        duration_secs: f64,
        status: WorkflowStatus,
    ) {
        self.record_workflow_completed_for_build(
            workflow_name,
            queue,
            BUILD_ID_LABEL_NONE,
            duration_secs,
            status,
        );
    }

    fn record_workflow_completed_for_build(
        &self,
        workflow_name: &str,
        queue: &str,
        build_id: &str,
        duration_secs: f64,
        status: WorkflowStatus,
    ) {
        self.0.workflow_duration.observe(
            vec![
                workflow_name.to_owned(),
                queue.to_owned(),
                status.as_str().to_owned(),
                build_id.to_owned(),
            ],
            duration_secs,
        );
    }

    fn record_activity_completed(
        &self,
        activity_name: &str,
        queue: &str,
        duration_secs: f64,
        status: ActivityStatus,
    ) {
        self.record_activity_completed_for_build(
            activity_name,
            queue,
            BUILD_ID_LABEL_NONE,
            duration_secs,
            status,
            None,
        );
    }

    fn record_activity_completed_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        build_id: &str,
        duration_secs: f64,
        status: ActivityStatus,
        _error_type: Option<&str>,
    ) {
        self.0.activity_duration.observe(
            vec![
                activity_name.to_owned(),
                queue.to_owned(),
                status.as_str().to_owned(),
                build_id.to_owned(),
            ],
            duration_secs,
        );
    }

    fn record_timer_started(&self, _duration_secs: f64) {
        self.0.timer_started.incr(Vec::new(), 1);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_queue_depth(&self, queue_name: &str, depth: u64) {
        self.0
            .queue_depth
            .set(vec![queue_name.to_owned()], depth as f64);
    }

    fn record_queue_paused(&self, queue: &str, paused: bool) {
        self.0
            .queue_paused
            .set(vec![queue.to_owned()], if paused { 1.0 } else { 0.0 });
    }

    fn record_cost_hold(&self, held: bool) {
        self.0
            .cost_hold
            .set(Vec::new(), if held { 1.0 } else { 0.0 });
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_dlq_entries(&self, shard: u16, depth: u64) {
        self.0
            .dlq_entries
            .set(vec![shard.to_string()], depth as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_dispatch_dropped_hints(&self, total: u64) {
        self.0.dispatch_dropped_hints.set(Vec::new(), total as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_notify_send_failures(&self, total: u64) {
        self.0.notify_send_failures.set(Vec::new(), total as f64);
    }

    fn record_tls_key_exchanges(&self, post_quantum: u64, classical: u64, refused: u64) {
        for (class, total) in [
            ("post_quantum", post_quantum),
            ("classical", classical),
            ("refused", refused),
        ] {
            self.0
                .tls_key_exchange
                .set_total(vec![class.to_owned()], total);
        }
    }

    fn record_notify_queue_usage(&self, ratio: f64) {
        self.0.notify_queue_usage.set(Vec::new(), ratio);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_workflow_cache_bytes(&self, bytes: u64) {
        self.0.workflow_cache_bytes.set(Vec::new(), bytes as f64);
    }

    fn record_schedule_run(&self, kind: &str, name: &str) {
        self.0
            .schedule_runs
            .incr(vec![kind.to_owned(), name.to_owned()], 1);
    }

    fn record_schedule_skipped(&self, kind: &str, name: &str, reason: &str) {
        self.0
            .schedule_skipped
            .incr(vec![kind.to_owned(), name.to_owned(), reason.to_owned()], 1);
    }

    fn record_schedule_skipped_n(&self, kind: &str, name: &str, reason: &str, count: u64) {
        self.0.schedule_skipped.incr(
            vec![kind.to_owned(), name.to_owned(), reason.to_owned()],
            count,
        );
    }

    fn record_retention_tick(
        &self,
        shard: u16,
        _candidate_count: u64,
        _deleted_count: u64,
        _duration_secs: f64,
    ) {
        // The `harvest.retention.deleted` counter is now owned by
        // `record_retention_deleted`, which carries a per-workflow-type label
        // (issue #737). Emitting it here too would double-count. Candidate
        // count and duration have no scrape metric today; the per-shard tick
        // observability point is kept as a no-op.
        let _ = shard;
    }

    fn record_retention_deleted(&self, workflow: &str, count: u64) {
        self.0
            .retention_deleted
            .incr(vec![workflow.to_owned()], count);
    }

    fn record_queue_oldest_pending_age(&self, queue_name: &str, age_secs: f64) {
        self.0
            .queue_oldest_pending_age
            .set(vec![queue_name.to_owned()], age_secs);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_worker_slots(&self, slot_type: SlotType, in_use: u64, available: u64) {
        self.0
            .worker_slots_in_use
            .set(vec![slot_type.as_str().to_owned()], in_use as f64);
        self.0
            .worker_slots_available
            .set(vec![slot_type.as_str().to_owned()], available as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_db_pool(&self, shard: u16, in_use: u64, idle: u64) {
        self.0
            .db_pool_in_use
            .set(vec![shard.to_string()], in_use as f64);
        self.0
            .db_pool_idle
            .set(vec![shard.to_string()], idle as f64);
    }

    fn record_db_pool_wait(&self, shard: u16, seconds: f64) {
        self.0
            .db_pool_wait
            .observe(vec![shard.to_string()], seconds);
    }

    fn record_db_query_duration(&self, op: DbOp, shard: u16, seconds: f64) {
        self.0
            .db_query_duration
            .observe(vec![op.as_str().to_owned(), shard.to_string()], seconds);
    }

    fn record_claim_duration(&self, kind: ClaimKind, shard: u16, seconds: f64) {
        self.0
            .db_claim_duration
            .observe(vec![kind.as_str().to_owned(), shard.to_string()], seconds);
    }

    fn record_owner_take_duration(&self, kind: ClaimKind, shard: u16, seconds: f64) {
        self.0
            .db_take_duration
            .observe(vec![kind.as_str().to_owned(), shard.to_string()], seconds);
    }

    fn record_persist_phase(&self, phase: PersistPhase, shard: u16, seconds: f64) {
        self.0
            .db_persist_phase
            .observe(vec![phase.as_str().to_owned(), shard.to_string()], seconds);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_worker_pollers(&self, queue: &str, pollers: u64) {
        self.0
            .worker_pollers
            .set(vec![queue.to_owned()], pollers as f64);
    }

    fn record_worker_outlier(&self, dimension: OutlierDimension, flagged: bool) {
        self.0.worker_outlier.set(
            vec![dimension.as_str().to_owned()],
            if flagged { 1.0 } else { 0.0 },
        );
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_worker_slot_target(&self, slot_type: SlotType, target: u64) {
        self.0
            .worker_slot_target
            .set(vec![slot_type.as_str().to_owned()], target as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_shard_stranded_pending(&self, shard: u16, count: u64) {
        self.0
            .shard_stranded_pending
            .set(vec![shard.to_string()], count as f64);
    }

    fn record_shard_dispatched(&self, shard: u16) {
        self.0.shard_dispatched.incr(vec![shard.to_string()], 1);
    }

    fn record_schedule_overdue(&self, kind: &str, name: &str, overdue: bool) {
        // Last-write-wins gauge per (kind, name): 1.0 when the schedule is overdue
        // relative to its own cadence, 0.0 when healthy (issue #696).
        self.0.schedule_overdue.set(
            vec![kind.to_owned(), name.to_owned()],
            f64::from(u8::from(overdue)),
        );
    }

    fn record_connector_received(&self, source: &str) {
        self.0.connector_received.incr(vec![source.to_owned()], 1);
    }

    fn record_connector_dispatched(&self, source: &str, outcome: ConnectorOutcome) {
        self.0
            .connector_dispatched
            .incr(vec![source.to_owned(), outcome.as_str().to_owned()], 1);
    }

    fn record_connector_poisoned(&self, source: &str, reason: PoisonReason) {
        self.0
            .connector_poisoned
            .incr(vec![source.to_owned(), reason.as_str().to_owned()], 1);
    }

    fn record_api_rate_limited(&self, route_class: &str, client_kind: &str) {
        self.0
            .api_rate_limited
            .incr(vec![route_class.to_owned(), client_kind.to_owned()], 1);
    }

    fn record_build_ramp_aborted(&self, queue: &str, reason: &str) {
        self.0
            .build_ramp_aborted
            .incr(vec![queue.to_owned(), reason.to_owned()], 1);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_connector_lag(&self, source: &str, lag: i64) {
        // A level, not an accumulation. Last-write-wins per source, so a
        // drained partition reads zero, not the sum of every polled sample.
        self.0
            .connector_lag
            .set(vec![source.to_owned()], lag as f64);
    }
}

fn zip_labels(label_names: &[&str], values: LabelValues) -> Vec<(String, String)> {
    label_names
        .iter()
        .map(|s| (*s).to_string())
        .zip(values)
        .collect()
}

fn push_counter(
    out: &mut Vec<MetricFamily>,
    name: &str,
    help: &str,
    label_names: &[&str],
    data: Vec<(LabelValues, u64)>,
) {
    if data.is_empty() {
        return;
    }
    #[allow(clippy::cast_precision_loss)]
    let samples = data
        .into_iter()
        .map(|(vals, v)| MetricSample {
            labels: zip_labels(label_names, vals),
            value: v as f64,
        })
        .collect();
    out.push(MetricFamily {
        name: name.to_string(),
        help: help.to_string(),
        kind: MetricKind::Counter,
        samples,
    });
}

fn push_gauge(
    out: &mut Vec<MetricFamily>,
    name: &str,
    help: &str,
    label_names: &[&str],
    data: Vec<(LabelValues, f64)>,
) {
    if data.is_empty() {
        return;
    }
    let samples = data
        .into_iter()
        .map(|(vals, value)| MetricSample {
            labels: zip_labels(label_names, vals),
            value,
        })
        .collect();
    out.push(MetricFamily {
        name: name.to_string(),
        help: help.to_string(),
        kind: MetricKind::Gauge,
        samples,
    });
}

fn push_histogram(
    out: &mut Vec<MetricFamily>,
    name: &str,
    help: &str,
    label_names: &[&str],
    data: Vec<(LabelValues, (u64, f64))>,
) {
    let rows = data
        .into_iter()
        .map(|(vals, stats)| (zip_labels(label_names, vals), stats))
        .collect();
    push_histogram_rows(out, name, help, rows);
}

/// One histogram row: its label pairs, its sample count and its sum.
type HistogramRow = (Vec<(String, String)>, (u64, f64));

/// [`push_histogram`] for rows that carry their own label pairs. One family
/// can then hold samples with different label sets (issue #2248).
#[allow(clippy::cast_precision_loss)]
fn push_histogram_rows(
    out: &mut Vec<MetricFamily>,
    name: &str,
    help: &str,
    rows: Vec<HistogramRow>,
) {
    if rows.is_empty() {
        return;
    }
    let mut count_samples = Vec::with_capacity(rows.len());
    let mut sum_samples = Vec::with_capacity(rows.len());
    for (labels, (count, sum)) in rows {
        count_samples.push(MetricSample {
            labels: labels.clone(),
            value: count as f64,
        });
        sum_samples.push(MetricSample { labels, value: sum });
    }
    out.push(MetricFamily {
        name: format!("{name}_count"),
        help: format!("{help} (sample count)"),
        kind: MetricKind::Counter,
        samples: count_samples,
    });
    out.push(MetricFamily {
        name: format!("{name}_sum"),
        help: format!("{help} (sum)"),
        kind: MetricKind::Counter,
        samples: sum_samples,
    });
}

/// The outcomes of the eager activity start.
fn push_eager_start_metric(families: &mut Vec<MetricFamily>, inner: &Inner) {
    push_counter(
        families,
        "harvest_activity_eager_start_total",
        "Total number of activity rows that could start with their decision, by outcome",
        &[METRIC_LABEL_OUTCOME],
        inner.activity_eager_start.snapshot(),
    );
}

/// The nine ADR-0001 §7 catalogue metrics named in issue #355.
fn push_catalogue_metrics(families: &mut Vec<MetricFamily>, inner: &Inner) {
    push_counter(
        families,
        "harvest_workflow_started_total",
        "Total number of workflow executions started",
        &[METRIC_LABEL_WORKFLOW, METRIC_LABEL_QUEUE],
        inner.workflow_started.snapshot(),
    );
    push_counter(
        families,
        "harvest_workflow_sla_breached_total",
        "Total number of workflow executions that breached their SLA",
        &[METRIC_LABEL_WORKFLOW, METRIC_LABEL_QUEUE],
        inner.workflow_sla_breached.snapshot(),
    );
    push_histogram(
        families,
        "harvest_workflow_duration",
        "Workflow execution duration in seconds",
        &[
            METRIC_LABEL_WORKFLOW,
            METRIC_LABEL_QUEUE,
            METRIC_LABEL_STATUS,
            METRIC_LABEL_BUILD_ID,
        ],
        inner.workflow_duration.snapshot(),
    );
    push_histogram(
        families,
        "harvest_activity_duration",
        "Activity execution duration in seconds",
        &[
            METRIC_LABEL_ACTIVITY,
            METRIC_LABEL_QUEUE,
            METRIC_LABEL_STATUS,
            METRIC_LABEL_BUILD_ID,
        ],
        inner.activity_duration.snapshot(),
    );
    push_counter(
        families,
        "harvest_timer_started_total",
        "Total number of durable timers started",
        &[],
        inner.timer_started.snapshot(),
    );
    push_gauge(
        families,
        "harvest_queue_depth",
        "Current pending task count per queue, capped at 10000",
        &[METRIC_LABEL_QUEUE],
        inner.queue_depth.snapshot(),
    );
    push_gauge(
        families,
        "harvest_queue_paused",
        "1 while an operator pause holds the queue, else 0",
        &[METRIC_LABEL_QUEUE],
        inner.queue_paused.snapshot(),
    );
    push_gauge(
        families,
        "harvest_cost_hold",
        "1 while a cost signal holds the deferrable activity types, else 0",
        &[],
        inner.cost_hold.snapshot(),
    );
    push_gauge(
        families,
        "harvest_dlq_entries",
        "Current dead-letter queue entry count per shard",
        &[METRIC_LABEL_SHARD],
        inner.dlq_entries.snapshot(),
    );
    push_counter(
        families,
        "harvest_schedule_runs_total",
        "Total number of schedule firings",
        &[METRIC_LABEL_KIND, METRIC_LABEL_NAME],
        inner.schedule_runs.snapshot(),
    );
    push_counter(
        families,
        "harvest_schedule_skipped_total",
        "Total number of skipped schedule firings",
        &[METRIC_LABEL_KIND, METRIC_LABEL_NAME, METRIC_LABEL_REASON],
        inner.schedule_skipped.snapshot(),
    );
    push_counter(
        families,
        "harvest_retention_deleted_total",
        "Total number of records deleted by the retention sweep, per workflow type",
        &[METRIC_LABEL_WORKFLOW],
        inner.retention_deleted.snapshot(),
    );
}

/// Metrics the engine's own `is_enabled()`-gated background samplers already
/// compute alongside the nine catalogue metrics above. They are implemented
/// so that sampler work is not silently discarded (see the module docs).
fn push_sampler_adjacent_metrics(families: &mut Vec<MetricFamily>, inner: &Inner) {
    push_gauge(
        families,
        "harvest_queue_oldest_pending_age",
        "Age in seconds of the oldest claimable pending task per queue",
        &[METRIC_LABEL_QUEUE],
        inner.queue_oldest_pending_age.snapshot(),
    );
    push_gauge(
        families,
        "harvest_worker_slots_in_use",
        "Currently occupied dispatch slots per slot type",
        &[METRIC_LABEL_SLOT_TYPE],
        inner.worker_slots_in_use.snapshot(),
    );
    push_gauge(
        families,
        "harvest_worker_slots_available",
        "Currently free dispatch slots per slot type",
        &[METRIC_LABEL_SLOT_TYPE],
        inner.worker_slots_available.snapshot(),
    );
    push_gauge(
        families,
        "harvest_worker_slot_target",
        "Adaptive slot tuner's current resize target per slot type",
        &[METRIC_LABEL_SLOT_TYPE],
        inner.worker_slot_target.snapshot(),
    );
    push_gauge(
        families,
        "harvest_shard_stranded_pending",
        "Claimable pending task demand per shard with no compatible worker",
        &[METRIC_LABEL_SHARD],
        inner.shard_stranded_pending.snapshot(),
    );
    push_counter(
        families,
        "harvest_shard_dispatched_total",
        "Tasks dispatched per shard by this worker's poll loop",
        &[METRIC_LABEL_SHARD],
        inner.shard_dispatched.snapshot(),
    );
    push_gauge(
        families,
        "harvest_schedule_overdue",
        "Whether a schedule is overdue to fire relative to its own cadence (1 = overdue, 0 = healthy)",
        &[METRIC_LABEL_KIND, METRIC_LABEL_NAME],
        inner.schedule_overdue.snapshot(),
    );
    push_gauge(
        families,
        "harvest_dispatch_dropped_hints",
        "Cumulative dispatch hints dropped because the background publisher queue was full",
        &[],
        inner.dispatch_dropped_hints.snapshot(),
    );
    push_gauge(
        families,
        "harvest_notify_send_failures",
        "Cumulative post-commit notifications lost to an error since process start",
        &[],
        inner.notify_send_failures.snapshot(),
    );
    push_gauge(
        families,
        "harvest_notify_queue_usage",
        "Largest Postgres notification queue usage a live notify sender read last (0 to 1)",
        &[],
        inner.notify_queue_usage.snapshot(),
    );
    push_gauge(
        families,
        "harvest_workflow_cache_bytes",
        "Estimated heap bytes that the in-process workflow cache holds",
        &[],
        inner.workflow_cache_bytes.snapshot(),
    );
}

/// DB-pool, DB op, poller and outlier families (issue #1815).
fn push_saturation_metrics(families: &mut Vec<MetricFamily>, inner: &Inner) {
    push_gauge(
        families,
        "harvest_db_pool_in_use",
        "Database connections the worker pool lends out now, per shard",
        &[METRIC_LABEL_SHARD],
        inner.db_pool_in_use.snapshot(),
    );
    push_gauge(
        families,
        "harvest_db_pool_idle",
        "Open database connections idle in the worker pool, per shard",
        &[METRIC_LABEL_SHARD],
        inner.db_pool_idle.snapshot(),
    );
    push_histogram(
        families,
        "harvest_db_pool_wait_duration",
        "Seconds a caller waits for a pooled connection",
        &[METRIC_LABEL_SHARD],
        inner.db_pool_wait.snapshot(),
    );
    let mut query_rows: Vec<_> = inner
        .db_query_duration
        .snapshot()
        .into_iter()
        .map(|(vals, stats)| {
            (
                zip_labels(&[METRIC_LABEL_OP, METRIC_LABEL_SHARD], vals),
                stats,
            )
        })
        .collect();
    query_rows.extend(
        inner
            .db_claim_duration
            .snapshot()
            .into_iter()
            .map(|(vals, stats)| {
                let mut labels =
                    vec![(METRIC_LABEL_OP.to_owned(), DbOp::Claim.as_str().to_owned())];
                labels.extend(zip_labels(&[METRIC_LABEL_KIND, METRIC_LABEL_SHARD], vals));
                (labels, stats)
            }),
    );
    query_rows.extend(
        inner
            .db_take_duration
            .snapshot()
            .into_iter()
            .map(|(vals, stats)| {
                let mut labels = vec![(METRIC_LABEL_OP.to_owned(), DB_OP_TAKE.to_owned())];
                labels.extend(zip_labels(&[METRIC_LABEL_KIND, METRIC_LABEL_SHARD], vals));
                (labels, stats)
            }),
    );
    push_histogram_rows(
        families,
        "harvest_db_query_duration",
        "Seconds one database operation takes",
        query_rows,
    );
    push_histogram(
        families,
        "harvest_db_persist_phase_duration",
        "Seconds one phase of a decision persist takes",
        &[METRIC_LABEL_PHASE, METRIC_LABEL_SHARD],
        inner.db_persist_phase.snapshot(),
    );
    push_gauge(
        families,
        "harvest_worker_pollers",
        "Poll loops on this worker that claim from the queue",
        &[METRIC_LABEL_QUEUE],
        inner.worker_pollers.snapshot(),
    );
    push_gauge(
        families,
        "harvest_worker_outlier",
        "1 when this worker is an outlier against its peers on the dimension",
        &[METRIC_LABEL_DIMENSION],
        inner.worker_outlier.snapshot(),
    );
}

/// Broker-connector families (issue #944).
///
/// The `.with_metrics_scrape()` path exposes the same four families as the
/// `metrics-rs` adapter. Shipped dashboard panels read them. A missing family
/// looks like an idle consumer.
fn push_connector_metrics(families: &mut Vec<MetricFamily>, inner: &Inner) {
    push_counter(
        families,
        "harvest_connector_received_total",
        "Total number of broker messages received by a connector, per binding",
        &[METRIC_LABEL_SOURCE],
        inner.connector_received.snapshot(),
    );
    push_counter(
        families,
        "harvest_connector_dispatched_total",
        "Total number of broker messages that reached a terminal disposition, per binding and outcome",
        &[METRIC_LABEL_SOURCE, METRIC_LABEL_OUTCOME],
        inner.connector_dispatched.snapshot(),
    );
    push_counter(
        families,
        "harvest_connector_poisoned_total",
        "Total number of broker messages dead-lettered, per binding and reason",
        &[METRIC_LABEL_SOURCE, METRIC_LABEL_REASON],
        inner.connector_poisoned.snapshot(),
    );
    push_gauge(
        families,
        "harvest_connector_lag",
        "Broker-reported work this connector still owes, per binding",
        &[METRIC_LABEL_SOURCE],
        inner.connector_lag.snapshot(),
    );
}

/// The API rate limiter family (issue #1827).
fn push_api_rate_limit_metrics(families: &mut Vec<MetricFamily>, inner: &Inner) {
    push_counter(
        families,
        "harvest_api_rate_limited_total",
        "Total number of API requests the rate limiter refused with 429, per route class and client kind",
        &[METRIC_LABEL_ROUTE_CLASS, METRIC_LABEL_CLIENT_KIND],
        inner.api_rate_limited.snapshot(),
    );
}

/// The TLS key exchange family (issue #2920).
fn push_tls_metrics(families: &mut Vec<MetricFamily>, inner: &Inner) {
    push_counter(
        families,
        "harvest_tls_key_exchange_total",
        "Total number of TLS key exchanges of this process, per class",
        &[METRIC_LABEL_CLASS],
        inner.tls_key_exchange.snapshot(),
    );
}

/// The ramp guard abort family (issue #1814).
fn push_build_ramp_metrics(families: &mut Vec<MetricFamily>, inner: &Inner) {
    push_counter(
        families,
        "harvest_build_ramp_aborted_total",
        "Total number of build ramps that the ramp guard aborted, per queue and reason",
        &[METRIC_LABEL_QUEUE, METRIC_LABEL_REASON],
        inner.build_ramp_aborted.snapshot(),
    );
}

impl MetricsSource for HarvestMetricsRecorder {
    fn collect(&self) -> Vec<MetricFamily> {
        let mut families = Vec::new();
        push_catalogue_metrics(&mut families, &self.0);
        push_eager_start_metric(&mut families, &self.0);
        push_sampler_adjacent_metrics(&mut families, &self.0);
        push_saturation_metrics(&mut families, &self.0);
        push_connector_metrics(&mut families, &self.0);
        push_api_rate_limit_metrics(&mut families, &self.0);
        push_build_ramp_metrics(&mut families, &self.0);
        push_tls_metrics(&mut families, &self.0);
        families
    }
}

#[cfg(test)]
// Each assertion compares a small whole-number count or sum with a literal.
// Such values are exact in f64, far below 2^53, so exact equality is safe.
#[allow(clippy::float_cmp)]
mod tests {
    use super::*;

    fn family<'a>(families: &'a [MetricFamily], name: &str) -> &'a MetricFamily {
        families
            .iter()
            .find(|f| f.name == name)
            .unwrap_or_else(|| panic!("missing family {name} in {families:?}"))
    }

    fn sample_value(family: &MetricFamily, labels: &[(&str, &str)]) -> f64 {
        family
            .samples
            .iter()
            .find(|s| {
                s.labels.len() == labels.len()
                    && labels
                        .iter()
                        .all(|(k, v)| s.labels.iter().any(|(sk, sv)| sk == k && sv == v))
            })
            .unwrap_or_else(|| panic!("missing sample {labels:?} in family {family:?}"))
            .value
    }

    #[test]
    fn no_families_emitted_before_any_recording() {
        let recorder = HarvestMetricsRecorder::new();
        assert!(recorder.collect().is_empty());
    }

    #[test]
    fn workflow_started_is_a_counter_with_workflow_and_queue_labels() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_workflow_started("onboarding", "default");
        recorder.record_workflow_started("onboarding", "default");
        recorder.record_workflow_started("billing", "priority");

        let families = recorder.collect();
        let f = family(&families, "harvest_workflow_started_total");
        assert_eq!(f.kind, MetricKind::Counter);
        assert_eq!(
            sample_value(f, &[("workflow", "onboarding"), ("queue", "default")]),
            2.0
        );
        assert_eq!(
            sample_value(f, &[("workflow", "billing"), ("queue", "priority")]),
            1.0
        );
    }

    #[test]
    fn workflow_duration_decomposes_into_count_and_sum_counters() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_workflow_completed("onboarding", "default", 1.5, WorkflowStatus::Completed);
        recorder.record_workflow_completed("onboarding", "default", 2.5, WorkflowStatus::Completed);

        let families = recorder.collect();
        let count_f = family(&families, "harvest_workflow_duration_count");
        let sum_f = family(&families, "harvest_workflow_duration_sum");
        assert_eq!(count_f.kind, MetricKind::Counter);
        assert_eq!(sum_f.kind, MetricKind::Counter);
        let labels = [
            ("workflow", "onboarding"),
            ("queue", "default"),
            ("status", "completed"),
            ("build_id", "none"),
        ];
        assert_eq!(sample_value(count_f, &labels), 2.0);
        assert_eq!(sample_value(sum_f, &labels), 4.0);
    }

    #[test]
    fn activity_duration_decomposes_into_count_and_sum_counters() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_activity_completed(
            "send_email",
            "email-workers",
            0.25,
            ActivityStatus::Completed,
        );

        let families = recorder.collect();
        let count_f = family(&families, "harvest_activity_duration_count");
        let sum_f = family(&families, "harvest_activity_duration_sum");
        let labels = [
            ("activity", "send_email"),
            ("queue", "email-workers"),
            ("status", "completed"),
            ("build_id", "none"),
        ];
        assert_eq!(sample_value(count_f, &labels), 1.0);
        assert_eq!(sample_value(sum_f, &labels), 0.25);
    }

    #[test]
    fn timer_started_is_an_unlabeled_counter() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_timer_started(30.0);
        recorder.record_timer_started(60.0);

        let families = recorder.collect();
        let f = family(&families, "harvest_timer_started_total");
        assert_eq!(f.kind, MetricKind::Counter);
        assert_eq!(f.samples.len(), 1);
        assert_eq!(f.samples[0].labels.len(), 0);
        assert_eq!(f.samples[0].value, 2.0);
    }

    #[test]
    fn queue_depth_is_a_last_write_wins_gauge() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_queue_depth("default", 5);
        recorder.record_queue_depth("default", 3);

        let families = recorder.collect();
        let f = family(&families, "harvest_queue_depth");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(sample_value(f, &[("queue", "default")]), 3.0);
    }

    /// The starter alert `harvest_queue_backlog_growth` leaves a paused queue
    /// out by this gauge (issue #2356). Without it, the alert fires on every
    /// pause of a deep queue.
    #[test]
    fn queue_paused_is_a_binary_gauge_labeled_by_queue() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_queue_paused("payments", true);
        recorder.record_queue_paused("default", true);
        recorder.record_queue_paused("default", false);

        let families = recorder.collect();
        let f = family(&families, "harvest_queue_paused");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(sample_value(f, &[("queue", "payments")]), 1.0);
        assert_eq!(sample_value(f, &[("queue", "default")]), 0.0);
    }

    /// The cost hold gauge has one unlabeled sample (autumn#1720).
    #[test]
    fn cost_hold_is_an_unlabeled_binary_gauge() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_cost_hold(true);
        let families = recorder.collect();
        let f = family(&families, "harvest_cost_hold");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(sample_value(f, &[]), 1.0);
        recorder.record_cost_hold(false);
        let families = recorder.collect();
        assert_eq!(
            sample_value(family(&families, "harvest_cost_hold"), &[]),
            0.0
        );
    }

    #[test]
    fn dlq_entries_is_a_gauge_labeled_by_shard() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_dlq_entries(0, 7);

        let families = recorder.collect();
        let f = family(&families, "harvest_dlq_entries");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(sample_value(f, &[("shard", "0")]), 7.0);
    }

    #[test]
    fn schedule_runs_is_a_counter_labeled_by_kind_and_name() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_schedule_run("cron", "nightly_report");

        let families = recorder.collect();
        let f = family(&families, "harvest_schedule_runs_total");
        assert_eq!(
            sample_value(f, &[("kind", "cron"), ("name", "nightly_report")]),
            1.0
        );
    }

    #[test]
    fn schedule_skipped_batches_via_record_schedule_skipped_n() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_schedule_skipped("cron", "nightly_report", "overlap");
        recorder.record_schedule_skipped_n("cron", "nightly_report", "overlap", 4);

        let families = recorder.collect();
        let f = family(&families, "harvest_schedule_skipped_total");
        assert_eq!(
            sample_value(
                f,
                &[
                    ("kind", "cron"),
                    ("name", "nightly_report"),
                    ("reason", "overlap")
                ]
            ),
            5.0
        );
    }

    #[test]
    fn sla_breached_is_a_counter_with_workflow_and_queue_labels() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_workflow_sla_breach("onboarding", "default");
        recorder.record_workflow_sla_breach("onboarding", "default");

        let families = recorder.collect();
        let f = family(&families, "harvest_workflow_sla_breached_total");
        assert_eq!(f.kind, MetricKind::Counter);
        assert_eq!(
            sample_value(f, &[("workflow", "onboarding"), ("queue", "default")]),
            2.0
        );
    }

    #[test]
    fn eager_start_is_a_counter_with_an_outcome_label() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_activity_eager_start("started");
        recorder.record_activity_eager_start("started");
        recorder.record_activity_eager_start("held");

        let families = recorder.collect();
        let f = family(&families, "harvest_activity_eager_start_total");
        assert_eq!(f.kind, MetricKind::Counter);
        assert_eq!(sample_value(f, &[("outcome", "started")]), 2.0);
        assert_eq!(sample_value(f, &[("outcome", "held")]), 1.0);
    }

    #[test]
    fn retention_deleted_is_a_counter_labeled_by_workflow() {
        // Issue #737: the `harvest.retention.deleted` counter is now owned by
        // `record_retention_deleted` and carries a per-workflow-type label; the
        // per-shard `record_retention_tick` no longer emits it (avoids
        // double-count). See metrics_rs_adapter.rs for the mirror.
        let recorder = HarvestMetricsRecorder::new();
        // A tick alone emits nothing for this counter now.
        recorder.record_retention_tick(0, 100, 42, 0.5);
        recorder.record_retention_deleted("onboarding", 42);

        let families = recorder.collect();
        let f = family(&families, "harvest_retention_deleted_total");
        assert_eq!(sample_value(f, &[("workflow", "onboarding")]), 42.0);
    }

    #[test]
    fn queue_oldest_pending_age_is_a_gauge_labeled_by_queue() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_queue_oldest_pending_age("default", 12.5);

        let families = recorder.collect();
        let f = family(&families, "harvest_queue_oldest_pending_age");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(sample_value(f, &[("queue", "default")]), 12.5);
    }

    /// Issue #1815: the DB-pool, poller and outlier readings render on the
    /// built-in endpoint, the two durations as `_count` and `_sum` pairs.
    #[test]
    fn saturation_and_outlier_metrics_render_with_bounded_labels() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_db_pool(2, 3, 5);
        recorder.record_db_pool_wait(2, 0.5);
        recorder.record_db_pool_wait(2, 0.25);
        recorder.record_db_query_duration(DbOp::Claim, 2, 0.125);
        recorder.record_claim_duration(ClaimKind::Activity, 2, 0.25);
        recorder.record_owner_take_duration(ClaimKind::Workflow, 2, 0.5);
        recorder.record_persist_phase(PersistPhase::Commit, 2, 0.0625);
        recorder.record_worker_pollers("email", 1);
        recorder.record_worker_outlier(OutlierDimension::FailureRatio, true);
        recorder.record_worker_outlier(OutlierDimension::LatencyP99, false);

        let families = recorder.collect();
        let in_use = family(&families, "harvest_db_pool_in_use");
        assert_eq!(in_use.kind, MetricKind::Gauge);
        assert_eq!(sample_value(in_use, &[("shard", "2")]), 3.0);
        let idle = family(&families, "harvest_db_pool_idle");
        assert_eq!(sample_value(idle, &[("shard", "2")]), 5.0);
        let wait = family(&families, "harvest_db_pool_wait_duration_count");
        assert_eq!(sample_value(wait, &[("shard", "2")]), 2.0);
        let wait_sum = family(&families, "harvest_db_pool_wait_duration_sum");
        assert_eq!(sample_value(wait_sum, &[("shard", "2")]), 0.75);
        let query = family(&families, "harvest_db_query_duration_count");
        assert_eq!(sample_value(query, &[("op", "claim"), ("shard", "2")]), 1.0);
        let query_sum = family(&families, "harvest_db_query_duration_sum");
        assert_eq!(
            sample_value(
                query_sum,
                &[("op", "claim"), ("kind", "activity"), ("shard", "2")]
            ),
            0.25
        );
        assert_eq!(
            sample_value(
                query_sum,
                &[("op", "take"), ("kind", "workflow"), ("shard", "2")]
            ),
            0.5
        );
        let phase = family(&families, "harvest_db_persist_phase_duration_sum");
        assert_eq!(
            sample_value(phase, &[("phase", "commit"), ("shard", "2")]),
            0.0625
        );
        let pollers = family(&families, "harvest_worker_pollers");
        assert_eq!(pollers.kind, MetricKind::Gauge);
        assert_eq!(sample_value(pollers, &[("queue", "email")]), 1.0);
        let outlier = family(&families, "harvest_worker_outlier");
        assert_eq!(
            sample_value(outlier, &[("dimension", "failure_ratio")]),
            1.0
        );
        assert_eq!(sample_value(outlier, &[("dimension", "latency_p99")]), 0.0);
    }

    #[test]
    fn worker_slots_are_gauges_labeled_by_slot_type() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_worker_slots(SlotType::Workflow, 3, 7);

        let families = recorder.collect();
        let in_use = family(&families, "harvest_worker_slots_in_use");
        let available = family(&families, "harvest_worker_slots_available");
        assert_eq!(in_use.kind, MetricKind::Gauge);
        assert_eq!(available.kind, MetricKind::Gauge);
        assert_eq!(sample_value(in_use, &[("slot_type", "workflow")]), 3.0);
        assert_eq!(sample_value(available, &[("slot_type", "workflow")]), 7.0);
    }

    #[test]
    fn worker_slot_target_is_a_gauge_labeled_by_slot_type() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_worker_slot_target(SlotType::Activity, 10);

        let families = recorder.collect();
        let f = family(&families, "harvest_worker_slot_target");
        assert_eq!(sample_value(f, &[("slot_type", "activity")]), 10.0);
    }

    #[test]
    fn shard_stranded_pending_is_a_gauge_labeled_by_shard() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_shard_stranded_pending(2, 9);

        let families = recorder.collect();
        let f = family(&families, "harvest_shard_stranded_pending");
        assert_eq!(sample_value(f, &[("shard", "2")]), 9.0);
    }

    #[test]
    fn shard_dispatched_is_a_counter_labeled_by_shard() {
        // Issue #961: the shipped undrained-shard alert reads
        // `harvest_shard_stranded_pending` (already rendered above) and uses
        // `harvest_shard_dispatched_total` to tell "no poller at all" from
        // "poller present but backlogged". This pins that the built-in
        // endpoint renders that discriminator too.
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_shard_dispatched(1);
        recorder.record_shard_dispatched(1);
        recorder.record_shard_dispatched(2);

        let families = recorder.collect();
        let f = family(&families, "harvest_shard_dispatched_total");
        assert_eq!(f.kind, MetricKind::Counter);
        assert_eq!(sample_value(f, &[("shard", "1")]), 2.0);
        assert_eq!(sample_value(f, &[("shard", "2")]), 1.0);
    }

    #[test]
    fn schedule_overdue_is_a_gauge_labeled_by_kind_and_name() {
        // Issue #696: the built-in scrape recorder must render
        // `harvest_schedule_overdue` (1 = overdue, 0 = healthy). Then the
        // recommended `with_metrics_scrape()` path exposes the primary overdue
        // gauge that the alert consumes, not only the metrics-rs adapter.
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_schedule_overdue("workflow", "foo", true);
        recorder.record_schedule_overdue("dag", "bar", false);

        let families = recorder.collect();
        let f = family(&families, "harvest_schedule_overdue");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(
            sample_value(f, &[("kind", "workflow"), ("name", "foo")]),
            1.0
        );
        assert_eq!(sample_value(f, &[("kind", "dag"), ("name", "bar")]), 0.0);
    }

    #[test]
    fn schedule_overdue_gauge_is_last_write_wins() {
        // A healthy → overdue → recovered transition must reflect the latest value.
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_schedule_overdue("workflow", "foo", true);
        recorder.record_schedule_overdue("workflow", "foo", false);

        let families = recorder.collect();
        let f = family(&families, "harvest_schedule_overdue");
        assert_eq!(
            sample_value(f, &[("kind", "workflow"), ("name", "foo")]),
            0.0
        );
    }

    #[test]
    fn tls_key_exchanges_render_as_one_counter_per_class() {
        // Issue #2920: each sample carries the running totals, so a later
        // sample replaces the earlier one.
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_tls_key_exchanges(1, 1, 0);
        recorder.record_tls_key_exchanges(4, 2, 1);

        let families = recorder.collect();
        let f = family(&families, "harvest_tls_key_exchange_total");
        assert_eq!(f.kind, MetricKind::Counter);
        assert_eq!(sample_value(f, &[("class", "post_quantum")]), 4.0);
        assert_eq!(sample_value(f, &[("class", "classical")]), 2.0);
        assert_eq!(sample_value(f, &[("class", "refused")]), 1.0);
    }

    #[test]
    fn dispatch_dropped_hints_is_an_unlabeled_last_write_wins_gauge() {
        // Issue #1429: the dispatch background publisher already counts
        // dropped hints (`dispatch::dropped_hints()`). This pins that the
        // built-in scrape recorder renders it. A later sample replaces the
        // earlier one rather than summing.
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_dispatch_dropped_hints(3);
        recorder.record_dispatch_dropped_hints(5);

        let families = recorder.collect();
        let f = family(&families, "harvest_dispatch_dropped_hints");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(f.samples.len(), 1);
        assert_eq!(f.samples[0].labels.len(), 0);
        assert_eq!(f.samples[0].value, 5.0);
    }

    #[test]
    fn notify_metrics_are_unlabeled_last_write_wins_gauges() {
        // Issue #1796: the notify module exposes a send-failure total and a
        // queue-usage ratio. This test pins that the built-in scrape recorder
        // renders both. A later sample replaces the earlier one.
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_notify_send_failures(2);
        recorder.record_notify_send_failures(4);
        recorder.record_notify_queue_usage(0.25);
        recorder.record_notify_queue_usage(0.5);

        let families = recorder.collect();
        let f = family(&families, "harvest_notify_send_failures");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(f.samples.len(), 1);
        assert_eq!(f.samples[0].labels.len(), 0);
        assert_eq!(f.samples[0].value, 4.0);

        let f = family(&families, "harvest_notify_queue_usage");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(f.samples.len(), 1);
        assert_eq!(f.samples[0].labels.len(), 0);
        assert_eq!(f.samples[0].value, 0.5);
    }

    /// The built-in scrape renders the workflow cache bytes. A later sample
    /// replaces the earlier one.
    #[test]
    fn workflow_cache_bytes_reach_the_built_in_scrape_endpoint() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_workflow_cache_bytes(1024);
        recorder.record_workflow_cache_bytes(4096);

        let families = recorder.collect();
        let f = family(&families, "harvest_workflow_cache_bytes");
        assert_eq!(f.kind, MetricKind::Gauge);
        assert_eq!(f.samples.len(), 1);
        assert_eq!(f.samples[0].labels.len(), 0);
        assert_eq!(f.samples[0].value, 4096.0);
    }

    #[test]
    fn ramp_guard_aborts_reach_the_built_in_scrape_endpoint() {
        // Issue #1814: without an override, the scrape drops every abort, and
        // the starter dashboard panel stays flat.
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_build_ramp_aborted("default", "failure_rate");
        recorder.record_build_ramp_aborted("default", "failure_rate");
        recorder.record_build_ramp_aborted("billing", "nd_block_rate");

        let families = recorder.collect();

        let aborted = family(&families, "harvest_build_ramp_aborted_total");
        assert_eq!(aborted.kind, MetricKind::Counter);
        assert_eq!(
            sample_value(aborted, &[("queue", "default"), ("reason", "failure_rate")]),
            2.0
        );
        assert_eq!(
            sample_value(
                aborted,
                &[("queue", "billing"), ("reason", "nd_block_rate")]
            ),
            1.0
        );
    }

    #[test]
    fn api_rate_limit_rejections_reach_the_built_in_scrape_endpoint() {
        // Issue #1827: without an override, the scrape drops every rejection.
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_api_rate_limited("mutating", "token");
        recorder.record_api_rate_limited("mutating", "token");
        recorder.record_api_rate_limited("read", "ip");

        let families = recorder.collect();

        let limited = family(&families, "harvest_api_rate_limited_total");
        assert_eq!(limited.kind, MetricKind::Counter);
        assert_eq!(
            sample_value(
                limited,
                &[("route_class", "mutating"), ("client_kind", "token")]
            ),
            2.0
        );
        assert_eq!(
            sample_value(limited, &[("route_class", "read"), ("client_kind", "ip")]),
            1.0
        );
    }

    #[test]
    fn connector_metrics_reach_the_built_in_scrape_endpoint() {
        // Issue #944: this recorder is per-metric hand-maintained. A new family that
        // is not overridden here falls through to the trait no-op, and
        // `.with_metrics_scrape()` DISCARDS every sample. The connector work shipped
        // dashboard panels, which makes that silence indistinguishable from a
        // healthy, idle consumer.
        use autumn_harvest::telemetry::{ConnectorOutcome, PoisonReason};

        let recorder = HarvestMetricsRecorder::new();
        recorder.record_connector_received("orders");
        recorder.record_connector_received("orders");
        recorder.record_connector_dispatched("orders", ConnectorOutcome::Dispatched);
        recorder.record_connector_dispatched("orders", ConnectorOutcome::IdempotentReplay);
        recorder.record_connector_poisoned("orders", PoisonReason::MappingRejected);
        recorder.record_connector_lag("orders", 42);

        let families = recorder.collect();

        let received = family(&families, "harvest_connector_received_total");
        assert_eq!(received.kind, MetricKind::Counter);
        assert_eq!(sample_value(received, &[("source", "orders")]), 2.0);

        let dispatched = family(&families, "harvest_connector_dispatched_total");
        assert_eq!(dispatched.kind, MetricKind::Counter);
        assert_eq!(
            sample_value(
                dispatched,
                &[("source", "orders"), ("outcome", "dispatched")]
            ),
            1.0
        );
        assert_eq!(
            sample_value(
                dispatched,
                &[("source", "orders"), ("outcome", "idempotent_replay")]
            ),
            1.0
        );

        let poisoned = family(&families, "harvest_connector_poisoned_total");
        assert_eq!(poisoned.kind, MetricKind::Counter);
        assert_eq!(
            sample_value(
                poisoned,
                &[("source", "orders"), ("reason", "mapping_rejected")]
            ),
            1.0
        );

        let lag = family(&families, "harvest_connector_lag");
        assert_eq!(lag.kind, MetricKind::Gauge);
        assert_eq!(sample_value(lag, &[("source", "orders")]), 42.0);
    }

    #[test]
    fn connector_lag_is_a_last_write_wins_gauge() {
        // Lag is a level, not an accumulation. A partition draining from 500
        // to 0 must read 0. A wedged one must keep reporting its backlog, not a
        // sum of every polled sample.
        use autumn_harvest::telemetry::ConnectorOutcome;

        let recorder = HarvestMetricsRecorder::new();
        recorder.record_connector_lag("orders", 500);
        recorder.record_connector_lag("orders", 0);
        // A second source keeps its own level.
        recorder.record_connector_lag("audit", 7);
        // Unrelated families must not be perturbed.
        recorder.record_connector_dispatched("audit", ConnectorOutcome::Dispatched);

        let families = recorder.collect();
        let lag = family(&families, "harvest_connector_lag");
        assert_eq!(sample_value(lag, &[("source", "orders")]), 0.0);
        assert_eq!(sample_value(lag, &[("source", "audit")]), 7.0);
    }

    #[test]
    fn clones_share_the_same_underlying_state() {
        let recorder = HarvestMetricsRecorder::new();
        let clone = recorder.clone();
        clone.record_workflow_started("onboarding", "default");

        let families = recorder.collect();
        let f = family(&families, "harvest_workflow_started_total");
        assert_eq!(
            sample_value(f, &[("workflow", "onboarding"), ("queue", "default")]),
            1.0
        );
    }

    #[test]
    fn render_prometheus_is_empty_before_any_recording() {
        let recorder = HarvestMetricsRecorder::new();
        assert_eq!(recorder.render_prometheus(), "");
    }

    #[test]
    fn render_prometheus_emits_help_type_and_a_labeled_counter_line() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_workflow_started("onboarding", "default");
        recorder.record_workflow_started("onboarding", "default");

        let text = recorder.render_prometheus();
        assert!(text.contains(
            "# HELP harvest_workflow_started_total Total number of workflow executions started"
        ));
        assert!(text.contains("# TYPE harvest_workflow_started_total counter\n"));
        assert!(text.contains(
            "harvest_workflow_started_total{workflow=\"onboarding\",queue=\"default\"} 2\n"
        ));
    }

    #[test]
    fn render_prometheus_emits_an_unlabeled_counter_line() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_timer_started(30.0);

        let text = recorder.render_prometheus();
        assert!(text.contains("# TYPE harvest_timer_started_total counter\n"));
        assert!(text.contains("harvest_timer_started_total 1\n"));
    }

    #[test]
    fn render_prometheus_decomposes_a_histogram_into_count_and_sum_families() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_activity_completed("send_email", "default", 1.5, ActivityStatus::Completed);
        recorder.record_activity_completed("send_email", "default", 2.5, ActivityStatus::Completed);

        let text = recorder.render_prometheus();
        assert!(text.contains("# TYPE harvest_activity_duration_count counter\n"));
        assert!(text.contains(
            "harvest_activity_duration_count{activity=\"send_email\",queue=\"default\",status=\"completed\",build_id=\"none\"} 2\n"
        ));
        assert!(text.contains("# TYPE harvest_activity_duration_sum counter\n"));
        assert!(text.contains(
            "harvest_activity_duration_sum{activity=\"send_email\",queue=\"default\",status=\"completed\",build_id=\"none\"} 4\n"
        ));
    }

    #[test]
    fn render_prometheus_escapes_a_backslash_in_a_label_value() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_workflow_started("a\\b", "q");
        assert!(recorder.render_prometheus().contains("workflow=\"a\\\\b\""));
    }

    #[test]
    fn render_prometheus_escapes_a_double_quote_in_a_label_value() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_workflow_started("a\"b", "q");
        assert!(recorder.render_prometheus().contains("workflow=\"a\\\"b\""));
    }

    #[test]
    fn render_prometheus_escapes_a_newline_in_a_label_value() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_workflow_started("a\nb", "q");
        assert!(recorder.render_prometheus().contains("workflow=\"a\\nb\""));
    }

    // ── build_id label on the latency families (issue #1814) ─────────────

    #[test]
    fn duration_families_carry_the_build_id_label() {
        let recorder = HarvestMetricsRecorder::new();
        recorder.record_workflow_completed_for_build(
            "onboarding",
            "default",
            "v2",
            1.5,
            WorkflowStatus::Failed,
        );
        recorder.record_activity_completed_for_build(
            "send_email",
            "default",
            "v2",
            0.25,
            ActivityStatus::Failed,
            Some("Timeout"),
        );
        recorder.record_workflow_completed("onboarding", "default", 2.0, WorkflowStatus::Completed);

        let families = recorder.collect();
        let wf = family(&families, "harvest_workflow_duration_count");
        let v2 = [
            ("workflow", "onboarding"),
            ("queue", "default"),
            ("status", "failed"),
            ("build_id", "v2"),
        ];
        assert_eq!(sample_value(wf, &v2), 1.0);
        let none = [
            ("workflow", "onboarding"),
            ("queue", "default"),
            ("status", "completed"),
            ("build_id", "none"),
        ];
        assert_eq!(sample_value(wf, &none), 1.0);
        let act = family(&families, "harvest_activity_duration_sum");
        let act_v2 = [
            ("activity", "send_email"),
            ("queue", "default"),
            ("status", "failed"),
            ("build_id", "v2"),
        ];
        assert_eq!(sample_value(act, &act_v2), 0.25);
    }
}
