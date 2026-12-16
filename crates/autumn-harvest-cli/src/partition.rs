//! The `partition` commands and the database write fences (issue #958).

use super::args::DrFormat;
use super::args::PartitionCommand;
use super::backup_verify::parse_shard_targets;
use super::dr::dr_connect;
use super::dr::dr_connect_read_only;
use super::error::CliError;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;

// ── `harvest partition` (issue #958) ───────────────────────────────────────

/// One `--expect-generation` value: `N` for every shard, or `<ID>=<N>` for
/// one shard (issue #1823).
///
/// Generations are per shard. After a partial or independent fence, the two
/// shards of a rebalance can hold different valid generations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpectGeneration {
    /// The shard this value covers, or `None` for every shard.
    pub shard: Option<i32>,
    /// The generation that holds write authority there.
    pub generation: i64,
}

/// Parse one `--expect-generation` value.
pub fn parse_expect_generation(raw: &str) -> Result<ExpectGeneration, String> {
    let number = |text: &str, what: &str| {
        text.trim()
            .parse::<i64>()
            .map_err(|_| format!("--expect-generation: `{text}` is not a valid {what}"))
    };
    match raw.split_once('=') {
        Some((shard, generation)) => {
            Ok(ExpectGeneration {
                shard: Some(i32::try_from(number(shard, "shard id")?).map_err(|_| {
                    format!("--expect-generation: shard id `{shard}` is out of range")
                })?),
                generation: number(generation, "generation")?,
            })
        }
        None => Ok(ExpectGeneration {
            shard: None,
            generation: number(raw, "generation")?,
        }),
    }
}

/// The generation stated for `shard`. A per-shard value overrides `N`.
///
/// # Errors
///
/// [`CliError::InvalidInput`] when the values name the same scope twice.
pub fn expected_generation_for(
    values: &[ExpectGeneration],
    shard: i32,
) -> Result<Option<i64>, CliError> {
    let pick = |scope: Option<i32>| -> Result<Option<i64>, CliError> {
        let mut found = values.iter().filter(|v| v.shard == scope);
        let first = found.next().map(|v| v.generation);
        if found.next().is_some() {
            return Err(CliError::InvalidInput(format!(
                "--expect-generation names {} more than once",
                scope.map_or_else(|| "every shard".to_string(), |s| format!("shard {s}"))
            )));
        }
        Ok(first)
    };
    let all = pick(None)?;
    Ok(pick(Some(shard))?.or(all))
}

/// Refuse a direct-database write on a shard without write authority
/// (issue #1823).
///
/// `harvest partition` and `harvest shard rebalance` connect to shard
/// databases directly, so the management API fence never sees them. The
/// operator states the generation that holds authority. A demoted primary is
/// still at an older one.
async fn direct_write_authority(
    conn: &mut autumn_harvest::diesel_async::AsyncPgConnection,
    shard_id: i32,
    expect_generation: &[ExpectGeneration],
    kind: autumn_harvest::replication::AdminWrite,
) -> Result<(), String> {
    let expected =
        expected_generation_for(expect_generation, shard_id).map_err(|e| e.to_string())?;
    autumn_harvest::replication::assert_admin_write_authority(
        conn,
        autumn_harvest::types::ShardId::new(shard_id),
        expected.map(autumn_harvest::replication::ShardGeneration::new),
        autumn_harvest::replication::DEFAULT_DR_SLOT_PREFIX,
        kind,
    )
    .await
    .map_err(|error| match error {
        autumn_harvest::HarvestError::Config(_) => format!(
            "{error} Pass --expect-generation <N> (or <ID>=<N> per shard), where N is the \
             generation `harvest dr status` reports on the promoted primary."
        ),
        other => other.to_string(),
    })
}

/// Open the fence barriers for one direct-database command on one database
/// (issue #1823), at the epochs the operator stated.
///
/// The command changes tables that every logical shard on the database
/// shares. So it holds a barrier for the named shard and for every other
/// shard whose generation row is on that database. A bump of any of them
/// then waits for the command. A named shard with no stated epoch has no DR
/// marker, so it needs no barrier. A colocated shard with no stated epoch is
/// refused: the command cannot hold its barrier.
///
/// A last guard then freezes the set of rows, so a shard provisioned during
/// the command cannot appear without a barrier. See
/// `autumn_harvest::replication::freeze_generation_rows_on`.
///
/// Each barrier takes its own connection. A bump cannot commit while the
/// caller holds them, so the command's DDL and row moves keep their
/// authority.
async fn database_fence(
    dsn: &str,
    shard_id: i32,
    expect_generation: &[ExpectGeneration],
) -> Result<Vec<autumn_harvest::replication::FencePassGuard>, String> {
    lock_database_fence(plan_database_fence(dsn, shard_id, expect_generation).await?).await
}

/// The connections of a [`database_fence`], open but holding no lock yet.
struct PlannedFence {
    /// One connection per guarded shard, with the epoch it must hold.
    passes: Vec<(
        autumn_harvest::types::ShardId,
        i64,
        autumn_harvest::diesel_async::AsyncPgConnection,
    )>,
    /// The connection of the row freeze.
    freeze: autumn_harvest::diesel_async::AsyncPgConnection,
}

/// The first half of [`database_fence`]: probe the database and open every
/// connection, with no lock taken (issue #1823). A command over several
/// databases plans them all before it locks any. A slow connection then
/// holds no barrier.
async fn plan_database_fence(
    dsn: &str,
    shard_id: i32,
    expect_generation: &[ExpectGeneration],
) -> Result<PlannedFence, String> {
    use autumn_harvest::types::ShardId;
    let rows = {
        let mut probe = dr_connect(dsn).await.map_err(|e| e.to_string())?;
        autumn_harvest::replication::probe_dr_markers(
            &mut probe,
            autumn_harvest::replication::DEFAULT_DR_SLOT_PREFIX,
        )
        .await
        .map_err(|e| e.to_string())?
        .generation_shards
    };
    let mut shards = vec![shard_id];
    for row in &rows {
        if !shards.contains(&row.as_i32()) {
            shards.push(row.as_i32());
        }
    }
    let mut plan = Vec::with_capacity(shards.len());
    for shard in shards {
        let Some(expected) =
            expected_generation_for(expect_generation, shard).map_err(|e| e.to_string())?
        else {
            if shard == shard_id {
                continue;
            }
            return Err(format!(
                "this database also holds the generation row of shard {shard}. The command \
                 changes tables that shard shares, so it must hold its barrier too. Pass \
                 --expect-generation <N> for every shard, or {shard}=<N>."
            ));
        };
        plan.push((ShardId::new(shard), expected));
    }
    // Issue #1823: every connection opens here, before any lock.
    let conns = futures::future::try_join_all(plan.iter().map(|_| dr_connect(dsn)))
        .await
        .map_err(|e| e.to_string())?;
    let freeze = dr_connect(dsn).await.map_err(|e| e.to_string())?;
    Ok(PlannedFence {
        passes: plan
            .into_iter()
            .zip(conns)
            .map(|((shard, expected), conn)| (shard, expected, conn))
            .collect(),
        freeze,
    })
}

/// The second half of [`database_fence`]: take every pass lock together,
/// then freeze the rows (issue #1823). Each lock waits a bounded time. A
/// bump that holds one lock then fails the command fast. Its other guards
/// drop before a bump on another shard times out.
async fn lock_database_fence(
    planned: PlannedFence,
) -> Result<Vec<autumn_harvest::replication::FencePassGuard>, String> {
    let guarded: Vec<autumn_harvest::types::ShardId> =
        planned.passes.iter().map(|(shard, ..)| *shard).collect();
    let mut guards =
        futures::future::try_join_all(planned.passes.into_iter().map(|(shard, expected, conn)| {
            autumn_harvest::replication::begin_fenced_pass_on(
                conn,
                shard,
                autumn_harvest::replication::ShardGeneration::new(expected),
            )
        }))
        .await
        .map_err(|e| e.to_string())?;
    // Frozen even when the table is empty: the first row must not appear
    // mid-command either.
    guards.push(
        autumn_harvest::replication::freeze_generation_rows_on(planned.freeze, &guarded)
            .await
            .map_err(|e| e.to_string())?,
    );
    Ok(guards)
}

/// [`direct_write_authority`] for every shard of a rebalance pool, before any
/// write. A rebalance moves history between two shards, so both must hold
/// authority. The returned guards hold each stated epoch until the caller
/// drops them, so a bump cannot commit while the rebalance writes.
///
/// The rebalance scans tables that every logical shard on a database
/// shares. So each database gets [`database_fence`], which guards every
/// shard with a row there, not only the configured ones.
pub async fn shard_pool_write_authority(
    pool: &autumn_harvest::shard::ShardedDbPool,
    targets: &[autumn_harvest::backup_verify::ShardTarget],
    expect_generation: &[ExpectGeneration],
) -> Result<Vec<autumn_harvest::replication::FencePassGuard>, CliError> {
    let mut guards = Vec::new();
    for (shard, shard_pool) in pool.iter_shards() {
        let mut conn = shard_pool
            .get()
            .await
            .map_err(|e| CliError::InvalidInput(format!("cannot connect to shard {shard}: {e}")))?;
        direct_write_authority(
            &mut conn,
            shard.as_i32(),
            expect_generation,
            autumn_harvest::replication::AdminWrite::Data,
        )
        .await
        .map_err(|e| CliError::InvalidInput(format!("shard {shard}: {e}")))?;
    }
    // Hold the barriers for the whole command, so a bump cannot commit while
    // the rebalance writes (issue #1823). One set for each database. Every
    // database's connections open first. Then the locks on all of them are
    // taken together, so a slow database holds no other's barrier.
    let mut fenced: Vec<&autumn_harvest::backup_verify::ShardTarget> = Vec::new();
    for target in targets {
        if fenced.iter().any(|seen| seen.dsn == target.dsn) {
            continue;
        }
        fenced.push(target);
    }
    let planned = futures::future::try_join_all(fenced.iter().map(|target| async move {
        plan_database_fence(&target.dsn, target.shard_id, expect_generation)
            .await
            .map_err(|e| CliError::InvalidInput(format!("shard {}: {e}", target.shard_id)))
    }))
    .await?;
    let locked = futures::future::try_join_all(planned.into_iter().zip(&fenced).map(
        |(plan, target)| async move {
            lock_database_fence(plan)
                .await
                .map_err(|e| CliError::InvalidInput(format!("shard {}: {e}", target.shard_id)))
        },
    ))
    .await?;
    guards.extend(locked.into_iter().flatten());
    Ok(guards)
}

/// What `harvest partition disable` did on one shard.
///
/// A named enum, not `Option<Option<_>>`. "Already unpartitioned" is a
/// successful no-op, not an absent result. The JSON that an operator's script
/// reads must spell the two differently.
#[derive(Debug)]
enum DisableOutcome {
    /// Reverted, discarding the rows the flat layout's constraints forbid.
    Reverted(autumn_harvest::partition::DisableReport),
    /// Already unpartitioned; nothing to do.
    AlreadyUnpartitioned,
}

impl DisableOutcome {
    fn to_json(&self) -> Value {
        match self {
            Self::Reverted(r) => serde_json::to_value(r).unwrap_or(Value::Null),
            Self::AlreadyUnpartitioned => json!({"already_unpartitioned": true}),
        }
    }
}

/// One shard's row in a `harvest partition` report.
///
/// A plain struct with a hand-written JSON projection, not a
/// `serde::Serialize` derive. This crate depends on `serde_json` but
/// deliberately not on `serde` itself (see `DrShardStatus`). One small
/// projection is a better trade than a new dependency. The embedded engine
/// types do derive `Serialize`, so `serde_json::to_value` handles them.
#[derive(Debug)]
pub struct PartitionShardReport {
    pub shard_id: i32,
    pub dsn: String,
    pub reachable: bool,
    pub unreachable_reason: Option<String>,
    layout: Option<autumn_harvest::partition::EventLayout>,
    partitions: Option<Vec<autumn_harvest::partition::PartitionInfo>>,
    maintenance: Option<autumn_harvest::partition::MaintenanceOutcome>,
    enable: Option<autumn_harvest::partition::EnableReport>,
    /// What a sweep WOULD do right now — read-only, from `status`.
    would_sweep: Option<autumn_harvest::partition::SweepOutcome>,
    /// Outcome of `disable`, when that is the verb.
    disable: Option<DisableOutcome>,
    pub error: Option<String>,
}

impl PartitionShardReport {
    const fn unreachable(shard_id: i32, dsn: String, reason: String) -> Self {
        Self {
            shard_id,
            dsn,
            reachable: false,
            unreachable_reason: Some(reason),
            layout: None,
            partitions: None,
            maintenance: None,
            enable: None,
            would_sweep: None,
            disable: None,
            error: None,
        }
    }

    const fn reachable(shard_id: i32, dsn: String) -> Self {
        Self {
            shard_id,
            dsn,
            reachable: true,
            unreachable_reason: None,
            layout: None,
            partitions: None,
            maintenance: None,
            enable: None,
            would_sweep: None,
            disable: None,
            error: None,
        }
    }

    fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("shard_id".into(), json!(self.shard_id));
        obj.insert("dsn".into(), json!(self.dsn));
        obj.insert("reachable".into(), json!(self.reachable));
        let mut put = |key: &str, value: Option<Value>| {
            if let Some(v) = value {
                obj.insert(key.to_string(), v);
            }
        };
        put(
            "unreachable_reason",
            self.unreachable_reason.as_ref().map(|v| json!(v)),
        );
        put(
            "layout",
            self.layout.and_then(|v| serde_json::to_value(v).ok()),
        );
        put(
            "partitions",
            self.partitions
                .as_ref()
                .and_then(|v| serde_json::to_value(v).ok()),
        );
        put(
            "maintenance",
            self.maintenance
                .as_ref()
                .and_then(|v| serde_json::to_value(v).ok()),
        );
        put(
            "enable",
            self.enable
                .as_ref()
                .and_then(|v| serde_json::to_value(v).ok()),
        );
        put(
            "would_sweep",
            self.would_sweep
                .as_ref()
                .and_then(|v| serde_json::to_value(v).ok()),
        );
        put(
            "disable",
            self.disable.as_ref().map(DisableOutcome::to_json),
        );
        put("error", self.error.as_ref().map(|v| json!(v)));
        Value::Object(obj)
    }
}

/// Dispatch for `harvest partition`.
///
/// # Errors
///
/// [`CliError::InvalidInput`] for a malformed `--shard` spec or a missing
/// confirmation flag on a destructive subcommand.
pub async fn run_partition(command: &PartitionCommand) -> Result<(), CliError> {
    match command {
        PartitionCommand::Plan {
            cohort_width_secs,
            lookahead_cohorts,
            allow_incompatible_publications,
        } => {
            let opts = autumn_harvest::partition::EnableOptions {
                cohort_width_secs: *cohort_width_secs,
                lookahead_cohorts: *lookahead_cohorts,
                allow_incompatible_publications: *allow_incompatible_publications,
                ..autumn_harvest::partition::EnableOptions::default()
            };
            opts.validate()
                .map_err(|e| CliError::InvalidInput(e.to_string()))?;
            println!(
                "{}",
                autumn_harvest::partition::migration_plan(
                    &opts,
                    autumn_harvest::jiff::Timestamp::now()
                )
            );
            Ok(())
        }
        PartitionCommand::Status { shards, format } => run_partition_status(shards, *format).await,
        PartitionCommand::Enable {
            shards,
            cohort_width_secs,
            lookahead_cohorts,
            lock_timeout_secs,
            confirm,
            expect_generation,
            allow_incompatible_publications,
            format,
        } => {
            if !confirm {
                return Err(CliError::InvalidInput(
                    "refusing to convert without --i-understand-the-lock-window: \
                     `enable` takes a brief ACCESS EXCLUSIVE lock on harvest_events, \
                     during which every append waits. On a populated table that window \
                     also covers two index builds and a full-table constraint validation \
                     — run `harvest partition plan` instead and follow its steps."
                        .to_string(),
                ));
            }
            let opts = autumn_harvest::partition::EnableOptions {
                cohort_width_secs: *cohort_width_secs,
                lookahead_cohorts: *lookahead_cohorts,
                lock_timeout: std::time::Duration::from_secs((*lock_timeout_secs).max(1)),
                allow_incompatible_publications: *allow_incompatible_publications,
            };
            opts.validate()
                .map_err(|e| CliError::InvalidInput(e.to_string()))?;
            run_partition_enable(shards, &opts, expect_generation, *format).await
        }
        PartitionCommand::Maintain {
            shards,
            lookahead_cohorts,
            max_drops,
            expect_generation,
            format,
        } => {
            run_partition_maintain(
                shards,
                *lookahead_cohorts,
                *max_drops,
                expect_generation,
                *format,
            )
            .await
        }
        PartitionCommand::Disable {
            shards,
            confirm,
            expect_generation,
            format,
        } => {
            if !confirm {
                return Err(CliError::InvalidInput(
                    "refusing to revert without --i-understand-this-rewrites-the-table: \
                     `disable` copies every surviving event row back into a plain table, \
                     which rewrites harvest_events in full."
                        .to_string(),
                ));
            }
            run_partition_disable(shards, expect_generation, *format).await
        }
    }
}

async fn run_partition_status(shards: &[String], format: DrFormat) -> Result<(), CliError> {
    let targets = parse_shard_targets(shards)?;
    let mut out = Vec::with_capacity(targets.len());
    for target in &targets {
        let redacted = autumn_harvest::backup_verify::redact_dsn(&target.dsn);
        // Read-only, like `dr status`, and enforced by Postgres rather than by
        // care: `status` is documented as safe against a production primary.
        let mut conn = match dr_connect_read_only(&target.dsn).await {
            Ok(conn) => conn,
            Err(error) => {
                out.push(PartitionShardReport::unreachable(
                    target.shard_id,
                    redacted,
                    error.to_string(),
                ));
                continue;
            }
        };
        let mut row = PartitionShardReport::reachable(target.shard_id, redacted);
        match autumn_harvest::partition::detect_layout(&mut conn).await {
            Ok(layout) => {
                row.layout = Some(layout);
                if layout.is_partitioned() {
                    match autumn_harvest::partition::list_partitions(&mut conn).await {
                        Ok(parts) => row.partitions = Some(parts),
                        Err(e) => row.error = Some(e.to_string()),
                    }
                    // The sweep's gate produces the `blocked` reasons. A status
                    // command that only listed partitions could not answer the
                    // question this command exists for. This is a read-only
                    // evaluation of the same gate: no lock, no DDL, no
                    // straggler delete.
                    match autumn_harvest::partition::evaluate(
                        &mut conn,
                        autumn_harvest::jiff::Timestamp::now(),
                        &autumn_harvest::partition::SweepOptions::default(),
                        None,
                    )
                    .await
                    {
                        Ok(sweep) => row.would_sweep = Some(sweep),
                        Err(e) => row.error = Some(e.to_string()),
                    }
                }
            }
            Err(e) => row.error = Some(e.to_string()),
        }
        out.push(row);
    }
    emit_partition_report(&out, format, "status")
}

/// The result of the prelude that `harvest partition enable|maintain|disable`
/// share (issue #2221).
// One value exists per shard and the caller moves it out at once. A box
// would add an allocation and no benefit.
#[allow(clippy::large_enum_variant)]
pub enum PartitionShardPrep {
    /// The shard is ready for its mutation.
    Ready {
        /// A connection that passed the authority check.
        conn: autumn_harvest::diesel_async::AsyncPgConnection,
        /// The fence barriers. Hold them until the mutation ends.
        fence: Vec<autumn_harvest::replication::FencePassGuard>,
        /// The report row for this shard, with no result filled in yet.
        row: PartitionShardReport,
    },
    /// The shard cannot be mutated. The row says why.
    Unavailable(PartitionShardReport),
}

/// Run the DR-fenced prelude for one shard (issue #1823).
///
/// The steps are: connect, check write authority, take the fence. The first
/// failing step ends the prelude. A connect failure gives an unreachable row.
/// An authority or fence failure gives a reachable row with its error set.
pub async fn prepare_partition_shard(
    target: &autumn_harvest::backup_verify::ShardTarget,
    expect_generation: &[ExpectGeneration],
) -> PartitionShardPrep {
    let redacted = autumn_harvest::backup_verify::redact_dsn(&target.dsn);
    let mut conn = match dr_connect(&target.dsn).await {
        Ok(conn) => conn,
        Err(error) => {
            return PartitionShardPrep::Unavailable(PartitionShardReport::unreachable(
                target.shard_id,
                redacted,
                error.to_string(),
            ));
        }
    };
    let mut row = PartitionShardReport::reachable(target.shard_id, redacted);
    if let Err(error) = direct_write_authority(
        &mut conn,
        target.shard_id,
        expect_generation,
        autumn_harvest::replication::AdminWrite::SchemaOnly,
    )
    .await
    {
        row.error = Some(error);
        return PartitionShardPrep::Unavailable(row);
    }
    // Held until this shard's mutation ends (issue #1823).
    match database_fence(&target.dsn, target.shard_id, expect_generation).await {
        Ok(fence) => PartitionShardPrep::Ready { conn, fence, row },
        Err(error) => {
            row.error = Some(error);
            PartitionShardPrep::Unavailable(row)
        }
    }
}

async fn run_partition_enable(
    shards: &[String],
    opts: &autumn_harvest::partition::EnableOptions,
    expect_generation: &[ExpectGeneration],
    format: DrFormat,
) -> Result<(), CliError> {
    let targets = parse_shard_targets(shards)?;
    let mut out = Vec::with_capacity(targets.len());
    for target in &targets {
        let (mut conn, fence, mut row) =
            match prepare_partition_shard(target, expect_generation).await {
                PartitionShardPrep::Ready { conn, fence, row } => (conn, fence, row),
                PartitionShardPrep::Unavailable(row) => {
                    out.push(row);
                    continue;
                }
            };
        // Per-shard independence is deliberate. A shard is a database. A
        // half-converted cluster is a supported state, because each shard's
        // layout is detected at runtime. So the lock timeout of one shard must
        // not abort the conversion of the rest.
        // A lost fence session stops the mutation. See `run_fenced_pass`.
        let enabled = autumn_harvest::replication::run_fenced_pass(&fence, async {
            // Issue #1823: the connection predates the pass, so it joins it.
            // A lost guard then ends its backend.
            let _member =
                autumn_harvest::replication::join_fenced_pass_direct(&target.dsn, &mut conn).await;
            autumn_harvest::partition::enable_partitioning(&mut conn, opts).await
        })
        .await
        .and_then(|done| done);
        match enabled {
            Ok(report) => row.enable = Some(report),
            Err(e) => row.error = Some(e.to_string()),
        }
        out.push(row);
    }
    emit_partition_report(&out, format, "enable")
}

async fn run_partition_maintain(
    shards: &[String],
    lookahead_cohorts: u32,
    max_drops: usize,
    expect_generation: &[ExpectGeneration],
    format: DrFormat,
) -> Result<(), CliError> {
    let targets = parse_shard_targets(shards)?;
    let sweep = autumn_harvest::partition::SweepOptions {
        max_drops,
        ..autumn_harvest::partition::SweepOptions::default()
    };
    let mut out = Vec::with_capacity(targets.len());
    for target in &targets {
        let (mut conn, fence, mut row) =
            match prepare_partition_shard(target, expect_generation).await {
                PartitionShardPrep::Ready { conn, fence, row } => (conn, fence, row),
                PartitionShardPrep::Unavailable(row) => {
                    out.push(row);
                    continue;
                }
            };
        // A lost fence session stops the pass. See `run_fenced_pass`.
        let maintained = autumn_harvest::replication::run_fenced_pass(&fence, async {
            // Issue #1823: the connection predates the pass, so it joins it.
            // A lost guard then ends its backend.
            let _member =
                autumn_harvest::replication::join_fenced_pass_direct(&target.dsn, &mut conn).await;
            autumn_harvest::partition::maintain(
                &mut conn,
                autumn_harvest::jiff::Timestamp::now(),
                lookahead_cohorts,
                &sweep,
                None,
                None,
            )
            .await
        })
        .await
        .and_then(|done| done);
        match maintained {
            Ok(outcome) => {
                // A pass that ran but did not COMPLETE comes back as `Ok` with
                // `last_error` set. An example is a `drain_default` that lost
                // its bounded lock attempt. Maintenance is best-effort and must
                // never fail a retention tick. The CLI is not a retention tick.
                // Without this, `harvest partition maintain` would print an
                // ordinary zero-drain report and exit 0. The DEFAULT partition
                // would stay undrained, and operator automation would never
                // notice.
                row.error.clone_from(&outcome.last_error);
                row.maintenance = Some(outcome);
            }
            Err(e) => row.error = Some(e.to_string()),
        }
        out.push(row);
    }
    emit_partition_report(&out, format, "maintain")
}

async fn run_partition_disable(
    shards: &[String],
    expect_generation: &[ExpectGeneration],
    format: DrFormat,
) -> Result<(), CliError> {
    let targets = parse_shard_targets(shards)?;
    let mut out = Vec::with_capacity(targets.len());
    for target in &targets {
        let (mut conn, fence, mut row) =
            match prepare_partition_shard(target, expect_generation).await {
                PartitionShardPrep::Ready { conn, fence, row } => (conn, fence, row),
                PartitionShardPrep::Unavailable(row) => {
                    out.push(row);
                    continue;
                }
            };
        // A lost fence session stops the mutation. See `run_fenced_pass`.
        let disabled = autumn_harvest::replication::run_fenced_pass(&fence, async {
            // Issue #1823: the connection predates the pass, so it joins it.
            // A lost guard then ends its backend.
            let _member =
                autumn_harvest::replication::join_fenced_pass_direct(&target.dsn, &mut conn).await;
            autumn_harvest::partition::disable_partitioning(&mut conn).await
        })
        .await
        .and_then(|done| done);
        match disabled {
            Ok(report) => {
                row.layout = Some(autumn_harvest::partition::EventLayout::Unpartitioned);
                // `None` = already unpartitioned. That is a successful no-op,
                // not a failure. `enable` on an already-partitioned shard exits
                // 0. A deployment script must be able to run `disable` twice
                // without the second run failing.
                row.disable = Some(report.map_or(
                    DisableOutcome::AlreadyUnpartitioned,
                    DisableOutcome::Reverted,
                ));
            }
            Err(e) => row.error = Some(e.to_string()),
        }
        out.push(row);
    }
    emit_partition_report(&out, format, "disable")
}

/// Render a report, and fail the process if any shard errored.
///
/// The nonzero exit is the point. Take `harvest partition enable --shard a
/// --shard b` that converted `a` and failed on `b`. It left a half-converted
/// cluster. A zero exit would let a deployment script move on regardless.
// One text/JSON report, field by field. Splitting it would scatter one
// operator-facing rendering across helpers that only print once each.
#[allow(clippy::too_many_lines)]
fn emit_partition_report(
    rows: &[PartitionShardReport],
    format: DrFormat,
    verb: &str,
) -> Result<(), CliError> {
    // `status` is read-only reporting and must not fail the process for an
    // unreachable shard. That matches `harvest dr status`. A monitoring script
    // should get the report for the shards it could reach. Only the MUTATING
    // verbs exit nonzero. For them, a partial result means a half-converted
    // cluster that a deployment script must not move on from.
    let fail_on_error = verb != "status";
    match format {
        DrFormat::Json => {
            let payload: Vec<Value> = rows.iter().map(PartitionShardReport::to_json).collect();
            println!(
                "{}",
                serde_json::to_string_pretty(&payload)
                    .map_err(|e| CliError::InvalidInput(e.to_string()))?
            );
        }
        DrFormat::Text => {
            for r in rows {
                println!("shard {} ({})", r.shard_id, r.dsn);
                if !r.reachable {
                    println!(
                        "  UNREACHABLE: {}",
                        r.unreachable_reason.as_deref().unwrap_or("unknown")
                    );
                    continue;
                }
                if let Some(layout) = &r.layout {
                    println!("  layout: {layout:?}");
                }
                if let Some(report) = &r.enable {
                    println!("  mode: {:?}", report.mode);
                    println!(
                        "  cohort width: {}s, partitions created: {}",
                        report.cohort_width_secs,
                        report.partitions_created.len()
                    );
                }
                if let Some(parts) = &r.partitions {
                    println!("  partitions: {}", parts.len());
                    for p in parts {
                        println!(
                            "    {:<40} {} .. {}",
                            p.name,
                            p.lower
                                .map_or_else(|| "MINVALUE".into(), autumn_harvest::time::rfc3339),
                            p.upper
                                .map_or_else(|| "MAXVALUE".into(), autumn_harvest::time::rfc3339),
                        );
                    }
                }
                if let Some(m) = &r.maintenance {
                    println!(
                        "  created: {}, drained rows: {}, dropped: {}, straggler rows: {}",
                        m.created.len(),
                        m.drained,
                        m.sweep.dropped.len(),
                        m.sweep.straggler_rows_deleted,
                    );
                    if m.sweep.truncated {
                        // Issue #1270 item 1's whole reason for existing. A
                        // pass that dropped and blocked nothing must not
                        // read as "shard is clean". It may really mean the
                        // pass ran out of budget before it looked at the rest.
                        println!("  sweep: truncated, ran out of budget before finishing");
                    }
                    if let Some(e) = &m.last_error {
                        println!("  INCOMPLETE: {e}");
                    }
                    // The answer to "why has space not come back?". Printed
                    // even when empty is noise, so only when there is
                    // something to explain.
                    for b in &m.sweep.blocked {
                        println!("  blocked: {b}");
                    }
                    // A partial catch-up: some of the lookahead window covered,
                    // some not. Named individually so an operator can tell
                    // exactly which range still lands in the DEFAULT partition.
                    for b in &m.lookahead_blocked {
                        println!("  lookahead blocked: {b}");
                    }
                }
                if let Some(sweep) = &r.would_sweep {
                    println!(
                        "  droppable now: {}, blocked: {}",
                        sweep.dropped.len(),
                        sweep.blocked.len()
                    );
                    if sweep.truncated {
                        println!("  sweep: truncated, ran out of budget before finishing");
                    }
                    for b in &sweep.blocked {
                        println!("  blocked: {b}");
                    }
                }
                match &r.disable {
                    Some(DisableOutcome::Reverted(d)) => println!(
                        "  reverted: {} orphan row(s) and {} duplicate row(s) discarded \
                         to rebuild the flat layout's constraints",
                        d.orphans_removed, d.duplicates_removed
                    ),
                    Some(DisableOutcome::AlreadyUnpartitioned) => {
                        println!("  already unpartitioned; nothing to do");
                    }
                    None => {}
                }
                if let Some(e) = &r.error {
                    println!("  ERROR: {e}");
                }
            }
        }
    }
    let failed: Vec<String> = rows
        .iter()
        .filter(|r| !r.reachable || r.error.is_some())
        .map(|r| r.shard_id.to_string())
        .collect();
    if failed.is_empty() || !fail_on_error {
        Ok(())
    } else {
        Err(CliError::InvalidInput(format!(
            "`partition {verb}` did not succeed on shard(s) {}: see the report above",
            failed.join(", ")
        )))
    }
}
