//! The `run_cli` entry point and its command dispatch.

use super::admin_requests::activity_mutation_should_gate;
use super::admin_requests::queue_mutation_exit_code;
use super::admin_requests::queue_mutation_should_gate;
use super::agent_answer;
use super::agent_demotion;
use super::agent_profile;
use super::agents;
use super::args::BackupCommand;
use super::args::Cli;
use super::args::OutputFormat;
use super::backup_verify::run_backup_verify;
use super::commands::Commands;
use super::commands::DebugCommand;
use super::commands::MigrateCommand;
use super::commands::SchemaCommand;
use super::commands::ShardCommand;
use super::commands::TokenCommand;
use super::det_check::run_det_check;
use super::dr::run_dr;
use super::error::CliError;
use super::history_sample::history_output_file;
use super::history_sample::history_sample_output_dir;
use super::history_sample::write_history_sample_bundle;
use super::http::execute;
use super::http::run_events_tail;
use super::http::run_worker_drain_wait;
use super::migrate::run_migrate_run;
use super::migrate::run_migrate_status;
use super::output::fanout_partial_notice;
use super::output::render_response;
use super::partition::run_partition;
use super::resource_commands::EventsCommand;
use super::resource_commands::WorkerCommand;
use super::retirement::retirement_check_exit_code;
use super::retirement::retirement_check_should_check;
use super::scaffold::run_new;
use super::schema_check::run_schema_check;
use super::schema_check::run_schema_update;
use super::shard::run_shard_rebalance;
use super::stored_dag;
use super::tables::canary_exit_code;
use super::tables::canary_should_gate;
use super::tables::preflight_exit_code;
use super::tables::shard_health_exit_code;
use super::tables::shard_health_should_gate;
use super::tables::version_usage_guard_exit_code;
use super::tables::version_usage_should_guard;
use super::token::run_token_bootstrap;
use super::tui;
use super::version_check::{CLI_VERSION, stale_for_preflight};
use super::workflow_commands::WorkflowCommand;
use super::workflow_tables::queue_coverage_exit_code;
use super::workflow_tables::queue_coverage_is_strict;
use super::workflow_tables::queue_coverage_should_gate;
use super::workflow_tables::queue_coverage_strict_failure;
use super::workflow_tables::workflow_reachability_exit_code;
use super::workflow_tables::workflow_reachability_should_gate;
use serde_json::Value;
use std::fs;

/// Run the CLI, print successful response data to stdout, and return errors.
///
/// # Errors
///
/// Returns an error if request construction, HTTP transport, response parsing,
/// or response formatting fails.
// A dispatcher: `if let ... return` guards for locally-handled commands, then
// the shared execute/render path. The local commands are det-check, schema,
// new, tui, debug, events, worker-drain-wait, backup verify and token
// bootstrap. Splitting it would only scatter the guards.
#[allow(clippy::too_many_lines)]
pub async fn run_cli(cli: Cli) -> Result<(), CliError> {
    // Each command may open a TLS connection. Apply the operator policy
    // before the first one, and fail on an unknown value (issue #2866).
    if let Some(policy) = autumn_harvest::pq_tls::policy_from_env()? {
        autumn_harvest::pq_tls::set_config_policy(policy);
    }
    // `backup verify` talks to scratch databases directly (read-only), not to
    // the management API: no HTTP, handled in-process (mirrors DetCheck).
    if let Commands::Backup {
        command:
            BackupCommand::Verify {
                shards,
                live_dsn,
                i_know_this_is_scratch,
                format,
                replay_sample,
                worker_stale_secs,
                probe_limit,
                default_shard,
            },
    } = &cli.command
    {
        return run_backup_verify(
            shards,
            live_dsn,
            *i_know_this_is_scratch,
            *format,
            *replay_sample,
            *worker_stale_secs,
            *probe_limit,
            *default_shard,
        )
        .await;
    }

    // `dr` talks to shard databases directly, not to the management API: a
    // regional failover is precisely when the management API may be
    // unreachable (mirrors `backup verify`).
    if let Commands::Dr { command } = &cli.command {
        return run_dr(command).await;
    }

    // `shard rebalance` moves rows between two shard databases. Like `dr` and
    // `partition`, it connects to them directly. The management API would
    // need a pool for both shards on one node.
    if let Commands::Shard { command } = &cli.command
        && matches!(
            command,
            ShardCommand::Rebalance { .. }
                | ShardCommand::RebalanceResume { .. }
                | ShardCommand::ReconcileMigratedSeals { .. }
        )
    {
        return run_shard_rebalance(command, cli.actor.as_deref()).await;
    }

    // `partition` is shard-local DDL and inspection. It connects to each shard
    // database directly, so, like `dr`, it runs in-process before the API
    // execute path.
    if let Commands::Partition { command } = &cli.command {
        return run_partition(command).await;
    }

    // det-check is read-only local source analysis: no HTTP, handled entirely
    // in-process before the API execute path (mirrors the Tui early-return).
    if let Commands::DetCheck {
        paths,
        format,
        deny_warnings,
        list_suppressions,
    } = &cli.command
    {
        return run_det_check(paths, *format, *deny_warnings, *list_suppressions);
    }

    // `debug` is a read-only local history analysis: no HTTP, no DB, no
    // activity execution (mirrors DetCheck).
    if let Commands::Debug { command } = &cli.command {
        return match command {
            DebugCommand::Replay {
                history,
                format,
                step,
                break_at_event_type,
                break_at_index,
                break_at_activity,
                break_at_signal,
                max_steps,
                tui,
            } => crate::debug::run_replay(
                history,
                *format,
                *step,
                break_at_event_type.as_deref(),
                *break_at_index,
                break_at_activity.as_deref(),
                break_at_signal.as_deref(),
                *max_steps,
                *tui,
            ),
            DebugCommand::Diff {
                left,
                right,
                format,
            } => crate::debug::run_diff(left, right, *format),
        };
    }

    // `schema` is read-only local file comparison: no HTTP, no DB (mirrors
    // DetCheck).
    if let Commands::Schema { command } = &cli.command {
        return match command {
            SchemaCommand::Check {
                baseline,
                current,
                format,
                require_current,
                acknowledged_in,
            } => run_schema_check(
                baseline,
                current,
                *format,
                *require_current,
                acknowledged_in.as_deref(),
            ),
            SchemaCommand::Update {
                baseline,
                current,
                acknowledge,
                recorded_in,
            } => run_schema_update(
                baseline,
                current,
                acknowledge.as_deref(),
                recorded_in.as_deref(),
            ),
        };
    }

    // `migrate` talks to the Harvest database directly (issue #1240). It uses
    // no HTTP and deliberately no running app. It is the step *before*
    // replicas roll, as `backup verify` is.
    if let Commands::Migrate { command } = &cli.command {
        return match command {
            MigrateCommand::Status {
                database_url,
                include_dir,
                format,
                check,
            } => run_migrate_status(database_url, include_dir, *format, *check).await,
            MigrateCommand::Run {
                database_url,
                include_dir,
                format,
                dry_run,
            } => run_migrate_run(database_url, include_dir, *format, *dry_run).await,
        };
    }

    // `new` is pure local file generation: no HTTP, no DB (mirrors DetCheck).
    if let Commands::New {
        name,
        path,
        force,
        template,
    } = &cli.command
    {
        return run_new(name, path.as_deref(), *force, *template);
    }

    // Token bootstrap is an OFFLINE seed: print the secret + INSERT SQL, open no
    // DB connection, issue no HTTP request (mirrors the DetCheck early-return).
    if let Commands::Token {
        command:
            TokenCommand::Bootstrap {
                name,
                scope,
                expires_at,
                created_by,
                tenant,
            },
    } = &cli.command
    {
        return run_token_bootstrap(
            name,
            scope,
            expires_at.as_deref(),
            created_by,
            tenant.as_deref(),
        );
    }

    if matches!(cli.command, Commands::Tui) {
        return tui::run_tui(&cli).await;
    }

    // SSE streaming: bypasses JSON execute path.
    if let Commands::Events {
        command:
            EventsCommand::Tail {
                execution_id,
                last_event_id,
            },
    } = &cli.command
    {
        return run_events_tail(&cli, execution_id, *last_event_id).await;
    }

    // `agents erase` sends several requests (issue #2267).
    if let Commands::Agents {
        command:
            agents::AgentCommand::Erase {
                agent_id,
                reason,
                wait_timeout_secs,
            },
    } = &cli.command
    {
        return agents::run_agent_erase(&cli, agent_id, reason.as_deref(), *wait_timeout_secs)
            .await;
    }

    // `agents demotion clear` reads the state, then sends one checked
    // clear for each entry (issue #3005).
    if let Commands::Agents {
        command:
            agents::AgentCommand::Demotion {
                command: agent_demotion::DemotionCommand::Clear(args),
            },
    } = &cli.command
    {
        return agent_demotion::run_demotion_clear(&cli, args).await;
    }

    // `agents profile activate` with no `--expected` reads the active
    // version, then swaps over it (issue #2374).
    if let Commands::Agents {
        command:
            agents::AgentCommand::Profile {
                command:
                    agent_profile::ProfileCommand::Activate {
                        kind,
                        version,
                        expected: None,
                    },
            },
    } = &cli.command
    {
        return agent_profile::run_profile_activate(&cli, kind, version).await;
    }

    // `agents profile policy <kind> set` reads the policy, changes the
    // named keys, then sends them over the revision that it read (issue
    // #2394).
    if let Commands::Agents {
        command:
            agents::AgentCommand::Profile {
                command:
                    agent_profile::ProfileCommand::Policy {
                        kind,
                        action: agent_profile::PolicyAction::Set(set),
                    },
            },
    } = &cli.command
    {
        return agent_profile::run_policy_set(&cli, kind, set).await;
    }

    // A stored DAG command with no `--expected` or hash reads the active
    // version first (issue #3269).
    if let Commands::Dag { command } = &cli.command
        && let Some(stored) = stored_dag::StoredDagCommand::of(command)
        && stored.reads_first()
    {
        return stored_dag::run_multi_step(&cli, &stored).await;
    }

    // --wait mode: issue drain then poll until Stopped or timeout.
    if let Commands::Worker {
        command:
            WorkerCommand::Drain {
                worker_id,
                wait: true,
                wait_timeout_secs,
                ..
            },
    } = &cli.command
    {
        return run_worker_drain_wait(&cli, worker_id, *wait_timeout_secs).await;
    }

    let response = match execute(&cli).await {
        Ok(v) => v,
        Err(err) => {
            // Issue #2972: a reserved name answers an agent wait, so the
            // refusal names the answer command.
            if let Commands::Workflow {
                command:
                    WorkflowCommand::Signal {
                        execution_id,
                        signal_name,
                        ..
                    },
            } = &cli.command
                && let Some(refusal) =
                    agent_answer::reserved_signal_refusal(execution_id, signal_name, &err)
            {
                return Err(refusal);
            }
            // Fail closed: a transport/API error on a reachability gate command must
            // exit 2 (deploy hazard) rather than exit 1 (generic error). Exit 1 is
            // labelled "transport/usage error" in the runbook and operators may
            // retry or ignore it; exit 2 unambiguously signals an unsafe answer.
            if workflow_reachability_should_gate(&cli) {
                return Err(CliError::WorkflowReachabilityGate {
                    context: err.to_string(),
                });
            }
            // Issue #774: the fail-closed convention of the reachability gate
            // above. A transport error on a queue-coverage deploy gate must
            // read as "deploy hazard" (exit 2), not a generic error (exit 1).
            if queue_coverage_should_gate(&cli) {
                return Err(CliError::QueueCoverageGate {
                    context: err.to_string(),
                });
            }
            return Err(err);
        }
    };
    // Issue #756: a degraded cross-shard read carries its partial-availability
    // warning on STDERR, keeping STDOUT a clean/parseable body (`-o json | jq`)
    // on both the happy and degraded paths. The operator still sees the warning.
    if let Some(notice) = fanout_partial_notice(&response) {
        eprintln!("{notice}");
    }
    // `render_response` is called inside each arm, not once up front. For a
    // bundle export it produces a pretty-printed copy of every sampled payload.
    // The default (non-JSON) arm discards it in favour of `summary`.
    // `write_history_sample_bundle` already serializes every fixture. A second
    // whole-response copy pushes a large export toward an OOM on a CI runner.
    if let Some(dir) = history_sample_output_dir(&cli) {
        // Issue #798: the sample export writes a replay BUNDLE, not a single
        // blob. It holds one fixture per sampled execution plus the coverage
        // manifest. The directory feeds `WorkflowReplayer::replay_bundle`
        // directly. `-o json` still prints the raw response for scripting.
        let summary = write_history_sample_bundle(&response, dir)?;
        if cli.output == OutputFormat::Json {
            println!("{}", render_response(&cli, &response)?);
        } else {
            print!("{summary}");
        }
    } else if let Some(path) = history_output_file(&cli) {
        let rendered = render_response(&cli, &response)?;
        fs::write(path, &rendered).map_err(|source| CliError::WriteOutput {
            path: path.display().to_string(),
            source,
        })?;
    } else {
        println!("{}", render_response(&cli, &response)?);
    }
    if matches!(cli.command, Commands::Preflight) {
        // The exit code stays the verdict of the server.
        if let Some(stale) = stale_for_preflight(&response, CLI_VERSION) {
            eprintln!("warning: {stale}");
        }
        let exit_code = preflight_exit_code(&response);
        if exit_code != 0 {
            let status = response
                .get("overall_status")
                .and_then(Value::as_str)
                .unwrap_or("fail")
                .to_string();
            return Err(CliError::PreflightGate { status });
        }
    }
    if shard_health_should_gate(&cli) && shard_health_exit_code(&response) != 0 {
        return Err(CliError::ShardHealthGate);
    }
    if version_usage_should_guard(&cli) && version_usage_guard_exit_code(&response) != 0 {
        return Err(CliError::VersionUsageGate);
    }
    if retirement_check_should_check(&cli) && retirement_check_exit_code(&response) != 0 {
        return Err(CliError::RetirementCheckGate);
    }
    if workflow_reachability_should_gate(&cli) && workflow_reachability_exit_code(&response) != 0 {
        return Err(CliError::WorkflowReachabilityGate {
            context: "orphaned verdict, in_use with type filter, or incomplete shard report"
                .to_string(),
        });
    }
    if queue_coverage_should_gate(&cli) && queue_coverage_exit_code(&response) != 0 {
        return Err(CliError::QueueCoverageGate {
            context: "uncovered queue or incomplete shard report".to_string(),
        });
    }
    if queue_coverage_is_strict(&cli)
        && let Some(context) = queue_coverage_strict_failure(&response)
    {
        return Err(CliError::QueueCoverageGate { context });
    }
    if queue_mutation_should_gate(&cli) && queue_mutation_exit_code(&response) != 0 {
        let detail = response
            .get("partial_failures")
            .and_then(Value::as_str)
            .unwrap_or("see response body")
            .to_string();
        return Err(CliError::QueuePartialMutation { detail });
    }
    // Same 207-is-2xx hazard as the queue mutation above. The response carries
    // the same `ok`/`status` contract, so the same body-level gate applies. A
    // hold that missed a shard must never look like success.
    if activity_mutation_should_gate(&cli) && queue_mutation_exit_code(&response) != 0 {
        let detail = response
            .get("partial_failures")
            .and_then(Value::as_str)
            .unwrap_or("see response body")
            .to_string();
        return Err(CliError::ActivityPartialMutation { detail });
    }
    if canary_should_gate(&cli) && canary_exit_code(&response) != 0 {
        let verdict = response
            .get("verdict")
            .and_then(Value::as_str)
            .unwrap_or("fail")
            .to_string();
        return Err(CliError::CanaryGate { verdict });
    }
    Ok(())
}
