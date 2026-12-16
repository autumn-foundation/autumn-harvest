//! The db half of the verifier: shard probes and cross-shard adjudication.

use diesel::sql_types::{BigInt, Nullable, Text, Timestamptz};
use diesel_async::{AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use jiff::Timestamp;
use uuid::Uuid;

use super::{
    Finding, FindingClass, MAX_FINDING_SAMPLES, MAX_REFERENCE_SCAN_PAGES, READ_ONLY_SESSION_SQL,
    ReplaySummary, RestoreVerifyReport, ShardTarget, ShardVerifyReport, VerifyOptions,
    compute_skew, redact_dsn,
};
use crate::shard::is_encodable_shard;
use crate::testing::WorkflowReplayer;
use crate::types::ShardId;

mod ref_resolve;
mod ref_scan;
mod replay;
mod shard;
mod trigger_resolve;
mod trigger_scan;
use ref_resolve::{
    WORKFLOW_KEY_LOOKUP_CHUNK, matching_workflow_executions, matching_workflow_keys, resolve_refs,
};
use ref_scan::collect_refs;
#[cfg(test)]
pub(super) use ref_scan::is_await_transport_failure;
use replay::replay_sample;
use shard::verify_shard;
use trigger_resolve::resolve_trigger_fires;
use trigger_scan::collect_trigger_fires;

/// One row of a bounded probe: a sample identifier plus the exact total.
/// A window function computes the total *before* `LIMIT`. So the count is
/// never truncated, even when only `probe_limit` identifiers are returned.
#[derive(diesel::QueryableByName)]
struct ProbeRow {
    #[diesel(sql_type = Text)]
    ident: String,
    #[diesel(sql_type = BigInt)]
    total: i64,
}

#[derive(diesel::QueryableByName)]
struct LatestEventRow {
    #[diesel(sql_type = Nullable<Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    latest: Option<Timestamp>,
}

#[derive(diesel::QueryableByName)]
struct CountRow {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

#[derive(diesel::QueryableByName)]
struct ExecIdRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
}

#[derive(diesel::QueryableByName)]
struct EventRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    workflow_exec_id: Uuid,
    #[diesel(sql_type = diesel::sql_types::Jsonb)]
    event_data: serde_json::Value,
    /// State of the OWNING execution, so the fold can tell a live
    /// dependency from a retained terminal caller's assertion.
    #[diesel(sql_type = diesel::sql_types::Text)]
    owner_state: String,
}

#[derive(diesel::QueryableByName)]
struct StateRow {
    #[diesel(sql_type = Text)]
    state: String,
}

#[derive(diesel::QueryableByName)]
struct ExistsRow {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    present: bool,
}

/// The `new_exec_id` a `WorkflowContinuedAsNew` event names, read as text so
/// a malformed value degrades to `None` rather than failing the query.
#[derive(diesel::QueryableByName)]
struct SuccessorRow {
    #[diesel(sql_type = Nullable<Text>)]
    new_exec_id: Option<String>,
}

/// The session-reclaim candidate set the scanner will *act* on.
///
/// `sessions::broken_session_candidates_query()` is only the broad SQL
/// scan. `sessions::resolve_broken_reason` then applies one Rust-side
/// suppression the SQL cannot express. A session whose ONLY qualifying
/// reason is an elapsed lease, but which still has a `RUNNING` member
/// task, is deliberately NOT broken. Member completion refreshes the lease,
/// so a long-running member is independent proof of progress.
///
/// Reusing the scan alone would over-report. Mirror the suppression here
/// so the report matches what the fleet actually reclaims. The host and
/// owning-workflow reasons take priority in the scanner, so they are
/// deliberately NOT suppressed.
fn session_candidates_matching_the_scanner() -> String {
    format!(
        "SELECT c.* FROM ({}) c WHERE NOT ( \
               EXISTS (SELECT 1 FROM harvest_task_queue q \
                       WHERE q.session_id = c.id AND q.state = 'RUNNING') \
               AND NOT EXISTS (SELECT 1 FROM harvest_workflow_executions e2 \
                       WHERE e2.id = c.workflow_exec_id \
                         AND e2.state IN ('COMPLETED', 'FAILED', 'CANCELLED', 'TIMED_OUT', \
                                          'TERMINATED', 'CONTINUED_AS_NEW')) \
               AND EXISTS (SELECT 1 FROM harvest_workers w2 \
                       WHERE w2.worker_id = c.host_worker_id \
                         AND w2.last_heartbeat_at > NOW() - ($1::bigint * INTERVAL '1 second') \
                         AND w2.status NOT IN ('Draining', 'Stopped')) \
             )",
        crate::sessions::broken_session_candidates_query()
    )
}

/// Wrap a caller-supplied selection predicate in a bounded, counted probe.
///
/// The inner query is *only ever* one of the engine's own read-only
/// selection predicates, or a hand-written `SELECT` in this module. It is
/// never caller input, so the string interpolation carries no injection
/// surface.
fn bounded(inner: &str, ident_expr: &str, limit: i64) -> String {
    format!(
        "SELECT {ident_expr} AS ident, COUNT(*) OVER () AS total \
             FROM ({inner}) sub ORDER BY 1 LIMIT {limit}"
    )
}

/// Establish a connection and pin the whole session **read only**.
///
/// Postgres then rejects any write with SQLSTATE 25006. So the server
/// enforces AC4's "never mutates" mechanically, not by code review of every
/// probe.
///
/// [`crate::pg_tls`] picks the transport from the `sslmode`, so a
/// managed Postgres that refuses plaintext is reachable.
async fn connect_read_only(dsn: &str) -> Result<AsyncPgConnection, String> {
    let mut conn = crate::pg_tls::connect(dsn)
        .await
        .map_err(|e| format!("connect failed: {e}"))?;
    conn.batch_execute(READ_ONLY_SESSION_SQL)
        .await
        .map_err(|e| format!("could not pin session read-only: {e}"))?;
    Ok(conn)
}

/// Run one probe and, if it matched anything, produce a [`Finding`].
async fn probe(
    conn: &mut AsyncPgConnection,
    class: FindingClass,
    shard_id: i32,
    sql: String,
    stale_bind: Option<i64>,
) -> Result<Option<Finding>, String> {
    let q = diesel::sql_query(sql);
    let rows: Vec<ProbeRow> = match stale_bind {
        Some(secs) => q.bind::<BigInt, _>(secs).load(conn).await,
        None => q.load(conn).await,
    }
    .map_err(|e| format!("{class} probe failed: {e}"))?;

    // NOTE: `rows.first()` (and `.iter().next()`) resolve to Diesel's
    // `QueryDsl::first` via auto-ref on `Vec`, so go through a plain slice.
    let Some(total) = rows.as_slice().first().map(|r| r.total) else {
        return Ok(None);
    };
    let total = u64::try_from(total).unwrap_or(0);
    if total == 0 {
        return Ok(None);
    }
    let samples: Vec<String> = rows.into_iter().map(|r| r.ident).collect();
    let truncated = samples.len() > MAX_FINDING_SAMPLES || total > samples.len() as u64;
    Ok(Some(
        Finding::new(class, Some(shard_id), total, samples).with_truncated(truncated),
    ))
}

/// A cross-shard reference discovered while scanning one shard's history.
#[derive(Debug, Clone)]
pub(super) struct PendingRef {
    pub kind: RefKind,
    /// The shard that owns `target`, decoded from the execution id.
    pub owner_shard: i32,
    pub target: Uuid,
    pub source_exec: Uuid,
    pub source_shard: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RefKind {
    /// Parent recorded `ChildWorkflowStarted` with no terminal yet.
    AwaitedChild,
    /// Parent recorded the child's terminal.
    ChildTerminalRecorded,
    /// An external signal/cancel/await request with no terminal.
    ExternalTarget,
    /// The caller recorded a *successful* external terminal, so the target
    /// shard must show the corresponding durable effect. A target restored
    /// to a point before the effect landed is a silent lost-effect break.
    /// The caller's own history says exactly that cannot happen.
    ExternalEffectDelivered(ExternalEffect),
}

/// Which durable effect a delivered external request asserts on the target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ExternalEffect {
    /// The named signal must be queued or already recorded on the target.
    ///
    /// `idempotency_key` is the ONLY per-delivery identity the engine
    /// persists on the target side (issue #521). `SignalReceived` carries
    /// just name and payload. `harvest_signals.idempotency_key` is set only
    /// when the caller supplied one. With a key the check is exact. Without
    /// one it can only ask whether *any* signal of that name survives. So
    /// an unkeyed hit is reported as `ExternalEffectUnverifiable`, not clean.
    Signal {
        name: String,
        idempotency_key: Option<String>,
    },
    /// The target must be terminal.
    Cancel,
    /// The target must be terminal.
    Await,
}

/// Whether the target shard still shows a recorded-as-delivered effect.
///
/// Tri-state rather than a bool. For an UNKEYED signal the engine persists
/// no per-delivery identity. So "a signal of this name is present" is not
/// proof that *this* delivery survived. Collapsing that to `true` reopens
/// the false-clean the whole class exists to prevent. Collapsing it to
/// `false` reports a false rollback on every repeated channel name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EffectVerdict {
    /// The effect is durably present on the target's shard.
    Survived,
    /// No trace of the effect at all -- definitive rollback.
    Lost,
    /// Same-named evidence exists but this delivery cannot be identified.
    Unverifiable,
}

impl ExternalEffect {
    /// Short label for report samples.
    const fn label(&self) -> &'static str {
        match self {
            Self::Signal { .. } => "signal",
            Self::Cancel => "cancel",
            Self::Await => "await",
        }
    }
}

/// Assemble the full report: per-shard probes, then cross-shard resolution.
pub(super) async fn run(
    targets: &[ShardTarget],
    options: &VerifyOptions,
    replayer: &WorkflowReplayer,
) -> RestoreVerifyReport {
    let mut shards = Vec::new();
    let mut refs = Vec::new();
    let mut fires: Vec<(i32, super::ResolvedFire)> = Vec::new();
    for target in targets {
        let (report, mut shard_refs, shard_fires) = verify_shard(target, options, replayer).await;
        refs.append(&mut shard_refs);
        fires.extend(shard_fires.into_iter().map(|f| (target.shard_id, f)));
        shards.push(report);
    }

    let mut cross_shard = resolve_refs(&refs, targets).await;

    // Route and adjudicate completion-trigger fires (issue #1401). A
    // router is built from the SUPPLIED shards only, so this depends on
    // the same "supply every shard" convention as `UninspectedShardReference`.
    let router_shards: Vec<ShardId> = targets.iter().map(|t| ShardId::new(t.shard_id)).collect();
    if !router_shards.is_empty() {
        let router = crate::shard::ShardRouter::new(
            router_shards.clone(),
            router_shards,
            ShardId::new(options.default_shard),
        );
        let super::RoutedTriggerFires {
            pending,
            uncertain,
            uncertain_count,
        } = super::route_trigger_fires(fires, &router);
        let mut trigger_findings =
            resolve_trigger_fires(&pending, targets, &shards, options.max_skew_secs).await;
        cross_shard.append(&mut trigger_findings);
        if uncertain_count > 0 {
            cross_shard.push(Finding::new(
                FindingClass::CompletionTriggerFireUnproven,
                None,
                uncertain_count,
                uncertain,
            ));
        }
    }

    // Guard the library entry point too, not only the CLI. `VerifyOptions`
    // is public and `default_shard` a plain field. A caller of
    // `verify_restore` directly (`with_default_shard`, or a struct
    // literal) can supply a value `owning_shard` can never match against
    // any real target. Every unencoded reference would then read as the
    // advisory `UninspectedShardReference`, letting a torn reference pass
    // at exit 0. This makes that outcome `Undetermined` (exit 2) instead,
    // whatever else the run found (issue #1205).
    if !is_encodable_shard(ShardId::new(options.default_shard)) {
        cross_shard.push(
            Finding::new(FindingClass::ProbeFailed, None, 1, Vec::new()).with_detail(format!(
                "VerifyOptions::default_shard `{}` cannot be encoded into an execution \
                     id (valid range is 0..={}); unencoded target resolution cannot be \
                     trusted for this run",
                options.default_shard,
                crate::shard::MAX_ENCODABLE_SHARD
            )),
        );
    }

    let skew = compute_skew(shards.iter().map(|s| s.latest_event_at));
    // Floored at zero, same as `absence_is_decisive_loss`'s own copy
    // of this tolerance (issue #1401). A negative
    // `max_skew_secs` must not flag every nonzero skew.
    let max_skew_secs = options.max_skew_secs.max(0);
    if let Some(secs) = skew
        && secs > max_skew_secs
    {
        cross_shard.push(
            Finding::new(FindingClass::RestorePointSkew, None, 1, Vec::new()).with_detail(format!(
                "newest-event timestamps differ by {secs}s across shards \
                             (threshold {max_skew_secs}s)"
            )),
        );
    }

    RestoreVerifyReport::assemble(jiff::Timestamp::now(), shards, cross_shard)
}
