//! Shard requests and the rebalance command.

use super::args::ApiRequest;
use super::backup_verify::parse_shard_targets;
use super::commands::ShardCommand;
use super::error::CliError;
use super::partition::shard_pool_write_authority;

pub fn shard_request(command: &ShardCommand) -> ApiRequest {
    match command {
        ShardCommand::Health {
            candidate_shard, ..
        } => candidate_shard.as_ref().map_or_else(
            || ApiRequest::get("/admin/shards/health"),
            |shard| ApiRequest::get(format!("/admin/shards/health?candidate_shard={shard}")),
        ),
        // Intercepted in `run_cli` and executed against the shard databases
        // directly (issue #964). They never reach the management API. Listed
        // here, not in a `_` arm, so a future shard subcommand is a compile
        // error until it declares which path it takes.
        ShardCommand::Rebalance { .. }
        | ShardCommand::RebalanceResume { .. }
        | ShardCommand::ReconcileMigratedSeals { .. } => {
            unreachable!("shard rebalance commands are dispatched in-process by run_cli")
        }
    }
}

/// Execute `harvest shard rebalance` / `shard rebalance-resume` against the
/// shard databases directly (issue #964).
#[allow(clippy::too_many_lines)] // Two sibling subcommands whose argument
// handling reads better side by side than split across helpers.
pub async fn run_shard_rebalance(
    command: &ShardCommand,
    actor: Option<&str>,
) -> Result<(), CliError> {
    use autumn_harvest::payload_codec::PayloadCodecs;
    use autumn_harvest::shard::ShardedDbPool;
    use autumn_harvest::types::ShardId;

    fn build_pool(
        targets: &[autumn_harvest::backup_verify::ShardTarget],
    ) -> Result<ShardedDbPool, CliError> {
        let default = targets.first().map_or(0, |t| t.shard_id);
        ShardedDbPool::from_dsns(
            targets
                .iter()
                .map(|t| (ShardId::new(t.shard_id), t.dsn.clone())),
            ShardId::new(default),
            4,
        )
        .map_err(|e| CliError::InvalidInput(e.to_string()))
    }

    fn require_shard(
        targets: &[autumn_harvest::backup_verify::ShardTarget],
        shard: i32,
        flag: &str,
    ) -> Result<(), CliError> {
        if targets.iter().any(|t| t.shard_id == shard) {
            return Ok(());
        }
        Err(CliError::InvalidInput(format!(
            "--{flag} names shard {shard}, but no --shard {shard}=<DSN> was supplied"
        )))
    }

    match command {
        ShardCommand::Rebalance {
            shards,
            from,
            to,
            limit,
            dry_run,
            after_created_at,
            after_execution_id,
            expect_generation,
            json,
        } => {
            let targets = parse_shard_targets(shards)?;
            require_shard(&targets, *from, "from")?;
            require_shard(&targets, *to, "to")?;
            if from == to {
                return Err(CliError::InvalidInput(
                    "--from and --to must name different shards".to_string(),
                ));
            }
            let pool = build_pool(&targets)?;
            // Held until the command ends. See `shard_pool_write_authority`.
            let fence = if *dry_run {
                Vec::new()
            } else {
                shard_pool_write_authority(&pool, &targets, expect_generation).await?
            };
            let after = after_created_at
                .zip(*after_execution_id)
                .map(|(at, id)| (at, autumn_harvest::types::ExecutionId::from_uuid(id)));
            // A lost fence session stops the command. See `run_fenced_pass`.
            let report = autumn_harvest::replication::run_fenced_pass(
                &fence,
                autumn_harvest::shard_rebalance::migrate_quiescent_executions_after(
                    &pool,
                    ShardId::new(*from),
                    ShardId::new(*to),
                    *limit,
                    *dry_run,
                    actor.unwrap_or("anonymous"),
                    &PayloadCodecs::default(),
                    after,
                ),
            )
            .await
            .and_then(|done| done)
            .map_err(|e| CliError::InvalidInput(e.to_string()))?;

            if *json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| CliError::InvalidInput(e.to_string()))?
                );
            } else {
                print!("{}", format_rebalance_report(&report));
            }
            Ok(())
        }
        ShardCommand::RebalanceResume {
            shards,
            from,
            limit,
            expect_generation,
            json,
        } => {
            let targets = parse_shard_targets(shards)?;
            require_shard(&targets, *from, "from")?;
            let pool = build_pool(&targets)?;
            let fence = shard_pool_write_authority(&pool, &targets, expect_generation).await?;
            // A lost fence session stops the command. See `run_fenced_pass`.
            let outcomes = autumn_harvest::replication::run_fenced_pass(
                &fence,
                autumn_harvest::shard_rebalance::resume_incomplete_migrations(
                    &pool,
                    ShardId::new(*from),
                    *limit,
                    actor.unwrap_or("anonymous"),
                    &PayloadCodecs::default(),
                ),
            )
            .await
            .and_then(|done| done)
            .map_err(|e| CliError::InvalidInput(e.to_string()))?;

            if *json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&outcomes)
                        .map_err(|e| CliError::InvalidInput(e.to_string()))?
                );
            } else if outcomes.is_empty() {
                println!("no unfinished shard migrations on shard {from}");
            } else {
                for outcome in &outcomes {
                    println!("{}", format_rebalance_outcome(outcome));
                }
            }
            Ok(())
        }
        ShardCommand::ReconcileMigratedSeals {
            shards,
            from,
            limit,
            after_migrated_at,
            after_execution_id,
            expect_generation,
            json,
        } => {
            let targets = parse_shard_targets(shards)?;
            require_shard(&targets, *from, "from")?;
            let pool = build_pool(&targets)?;
            let fence = shard_pool_write_authority(&pool, &targets, expect_generation).await?;
            let after = after_migrated_at
                .zip(*after_execution_id)
                .map(|(at, id)| (at, autumn_harvest::types::ExecutionId::from_uuid(id)));
            // A lost fence session stops the command. See `run_fenced_pass`.
            let (reconciled, failures, next_cursor) = autumn_harvest::replication::run_fenced_pass(
                &fence,
                autumn_harvest::shard_rebalance::reconcile_migrated_seals_after(
                    &pool,
                    ShardId::new(*from),
                    *limit,
                    after,
                ),
            )
            .await
            .and_then(|done| done)
            .map_err(|e| CliError::InvalidInput(e.to_string()))?;

            if *json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "reconciled": reconciled,
                        "failures": failures,
                        "next_scan_cursor": next_cursor.map(|(at, id)| serde_json::json!({
                            "migrated_at": autumn_harvest::time::rfc3339(at),
                            "execution_id": id.as_uuid(),
                        })),
                    }))
                    .map_err(|e| CliError::InvalidInput(e.to_string()))?
                );
            } else {
                println!("reconciled {reconciled} seal(s) on shard {from}");
                for failure in &failures {
                    println!("  failed    {}  ({})", failure.execution_id, failure.reason);
                }
                if let Some((at, id)) = next_cursor {
                    println!(
                        "more may remain past this window; resume with:\n  \
                         --after-migrated-at {} --after-execution-id {}",
                        autumn_harvest::time::rfc3339(at),
                        id.as_uuid()
                    );
                }
            }
            Ok(())
        }
        ShardCommand::Health { .. } => unreachable!("health goes through the management API"),
    }
}

/// One line per execution, plus a summary — the progress report AC8 asks for.
fn format_rebalance_report(
    report: &autumn_harvest::shard_rebalance::MigrationBatchReport,
) -> String {
    use std::fmt::Write as _;

    let mut out = String::new();
    let mode = if report.dry_run { " (dry run)" } else { "" };
    let _ = writeln!(
        out,
        "shard rebalance {} -> {}{mode}",
        report.source_shard.as_i32(),
        report.target_shard.as_i32()
    );
    for outcome in &report.outcomes {
        out.push_str("  ");
        out.push_str(&format_rebalance_outcome(outcome));
        out.push('\n');
    }
    let _ = writeln!(
        out,
        "\nexamined {}  migrated {}  would-migrate {}  skipped {}  aborted {}",
        report.examined,
        report.migrated(),
        report.would_migrate(),
        report.skipped(),
        report.aborted()
    );
    if let Some((at, id)) = report.next_scan_cursor {
        let _ = writeln!(
            out,
            "more may remain past this window; resume with:\n  \
             --after-created-at {} --after-execution-id {}",
            autumn_harvest::time::rfc3339(at),
            id.as_uuid()
        );
    }
    out
}

fn format_rebalance_outcome(outcome: &autumn_harvest::shard_rebalance::MigrationOutcome) -> String {
    use autumn_harvest::shard_rebalance::MigrationOutcome;
    match outcome {
        MigrationOutcome::Migrated {
            execution_id,
            fingerprint,
        } => format!(
            "migrated      {execution_id}  (verified {})",
            &fingerprint[..fingerprint.len().min(12)]
        ),
        MigrationOutcome::WouldMigrate { execution_id } => {
            format!("would-migrate {execution_id}")
        }
        MigrationOutcome::Skipped {
            execution_id,
            blockers,
        } => format!(
            "skipped       {execution_id}  ({})",
            blockers
                .iter()
                .map(|b| b.describe())
                .collect::<Vec<_>>()
                .join("; ")
        ),
        MigrationOutcome::Aborted {
            execution_id,
            reason,
        } => format!("aborted       {execution_id}  ({reason})"),
    }
}
