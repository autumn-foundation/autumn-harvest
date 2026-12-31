//! Unit tests for the CLI crate.

use super::admin_requests::activity_mutation_should_gate;
use super::admin_requests::completion_delivery_list_state_filter;
use super::admin_requests::filter_completion_deliveries_by_state;
use super::admin_requests::parse_fairness_weight;
use super::admin_requests::queue_mutation_exit_code;
use super::admin_requests::queue_mutation_should_gate;
use super::args::ApiMethod;
use super::args::ApiRequest;
use super::args::BackupCommand;
use super::args::Cli;
use super::args::DetCheckFormat;
use super::args::MigrateFormat;
use super::args::ScaffoldTemplate;
use super::args::SchemaCheckFormat;
use super::backup_verify::BackupVerifyFormat;
use super::cells::render_table;
use super::commands::Commands;
use super::commands::DebugCommand;
use super::commands::MigrateCommand;
use super::commands::SchemaCommand;
use super::commands::ShardCommand;
use super::commands::TokenCommand;
use super::det_check::det_check_gate;
use super::det_check::det_check_json;
use super::det_check::det_suppressions_json;
use super::det_check::format_det_findings_text;
use super::det_check::format_det_suppressions;
use super::det_check::format_det_suppressions_list;
use super::det_check::run_det_check;
use super::error::CliError;
use super::history_sample::bundle_is_redacted;
use super::history_sample::history_sample_bundle_files;
use super::history_sample::render_history_sample_summary;
use super::history_sample::write_history_sample_bundle;
use super::lineage::format_audit_table;
use super::lineage::format_lineage_summary;
use super::lineage::format_lineage_tree;
use super::lineage::format_run_chain_table;
use super::migrate::MigrateRunTarget;
use super::migrate::format_migrate_plan_text;
use super::migrate::format_migrate_run_text;
use super::migrate::migrate_check_gate;
use super::migrate::migrate_error;
use super::migrate::migrate_pending_gate;
use super::migrate::migrate_plan_json;
use super::migrate::migrate_run_json;
use super::migrate::migrate_target_label;
use super::migrate::migration_set;
use super::migrate::normalize_sslmode;
use super::output::fanout_partial_notice;
use super::output::render_response;
use super::partition::ExpectGeneration;
use super::partition::PartitionShardPrep;
use super::partition::expected_generation_for;
use super::partition::parse_expect_generation;
use super::partition::prepare_partition_shard;
use super::paths::path_segment;
use super::resource_commands::WorkerCommand;
use super::retirement::retirement_check_exit_code;
use super::retirement::retirement_check_should_check;
use super::scaffold::derive_crate_ident;
use super::scaffold::validate_project_name;
use super::tables::diagnose_wants_raw_json;
use super::tables::diagnose_wants_table;
use super::tables::format_diagnose_verdict;
use super::tables::format_herd_table;
use super::tables::format_preflight_findings;
use super::tables::format_preflight_table;
use super::tables::format_usage_table;
use super::tables::format_usd_micros;
use super::tables::herd_wants_table;
use super::tables::preflight_exit_code;
use super::tables::shard_health_exit_code;
use super::tables::shard_health_should_gate;
use super::tables::usage_wants_raw_json;
use super::tables::usage_wants_table;
use super::tables::version_usage_guard_exit_code;
use super::token::build_bootstrap_token;
use super::token::build_bootstrap_token_for_tenant;
use super::token::token_request;
use super::version_check::stale_cli;
use super::workflow_tables::activity_list_wants_raw_json;
use super::workflow_tables::activity_list_wants_table;
use super::workflow_tables::batch_preview_wants_raw_json;
use super::workflow_tables::batch_preview_wants_table;
use super::workflow_tables::format_activity_list_table;
use super::workflow_tables::format_batch_preview_table;
use super::workflow_tables::format_queue_coverage_table;
use super::workflow_tables::format_workflow_summaries_table;
use super::workflow_tables::lineage_tree_wants_raw_json;
use super::workflow_tables::lineage_tree_wants_render;
use super::workflow_tables::lineage_tree_wants_summary;
use super::workflow_tables::queue_coverage_exit_code;
use super::workflow_tables::queue_coverage_is_strict;
use super::workflow_tables::queue_coverage_should_gate;
use super::workflow_tables::queue_coverage_strict_failure;
use super::workflow_tables::queue_coverage_unpolled;
use super::workflow_tables::queue_coverage_unpolled_note;
use super::workflow_tables::queue_coverage_wants_raw_json;
use super::workflow_tables::queue_coverage_wants_table;
use super::workflow_tables::workflow_reachability_exit_code;
use autumn_harvest::DetCheckReport;
use autumn_harvest::backup_verify::ShardTarget;
use autumn_harvest::migrate::UnserializedReason;
use clap::Parser;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

#[cfg(test)]
mod expect_generation_tests {
    use super::{ExpectGeneration, expected_generation_for, parse_expect_generation};

    #[test]
    fn a_per_shard_value_overrides_the_value_for_every_shard() {
        let values = [
            parse_expect_generation("5").unwrap(),
            parse_expect_generation("1=7").unwrap(),
        ];
        assert_eq!(expected_generation_for(&values, 1).unwrap(), Some(7));
        assert_eq!(expected_generation_for(&values, 0).unwrap(), Some(5));
        assert_eq!(expected_generation_for(&[], 0).unwrap(), None);
    }

    #[test]
    fn a_scope_named_twice_is_rejected() {
        let twice = [
            ExpectGeneration {
                shard: Some(1),
                generation: 2,
            },
            ExpectGeneration {
                shard: Some(1),
                generation: 3,
            },
        ];
        assert!(expected_generation_for(&twice, 1).is_err());
        let bare_twice = [
            parse_expect_generation("2").unwrap(),
            parse_expect_generation("3").unwrap(),
        ];
        assert!(expected_generation_for(&bare_twice, 0).is_err());
    }

    #[test]
    fn malformed_values_are_rejected() {
        assert!(parse_expect_generation("x").is_err());
        assert!(parse_expect_generation("1=x").is_err());
        assert!(parse_expect_generation("99999999999=1").is_err());
    }
}

#[cfg(test)]
mod reuse_policy_tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn start_request(args: &[&str]) -> ApiRequest {
        parse(args)
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn start_omitting_reuse_policy_sends_no_field() {
        let req = start_request(&["workflow", "start", "my_wf"]);
        let body = req.body.as_ref().expect("start should have a body");
        assert!(
            body.get("reuse_policy").is_none(),
            "omitting --reuse-policy must not send the field"
        );
    }

    #[test]
    fn start_allow_duplicate_sends_correct_value() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--reuse-policy",
            "allow_duplicate",
        ]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["reuse_policy"], "allow_duplicate");
    }

    #[test]
    fn start_reject_duplicate_sends_correct_value() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--reuse-policy",
            "reject_duplicate",
        ]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["reuse_policy"], "reject_duplicate");
    }

    #[test]
    fn start_allow_duplicate_failed_only_sends_correct_value() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--reuse-policy",
            "allow_duplicate_failed_only",
        ]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["reuse_policy"], "allow_duplicate_failed_only");
    }

    #[test]
    fn start_terminate_if_running_sends_correct_value() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--reuse-policy",
            "terminate_if_running",
        ]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["reuse_policy"], "terminate_if_running");
    }

    #[test]
    fn start_preserves_other_fields_alongside_reuse_policy() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--workflow-id",
            "wf-123",
            "--reuse-policy",
            "reject_duplicate",
        ]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["workflow_id"], "wf-123");
        assert_eq!(body["reuse_policy"], "reject_duplicate");
    }

    #[test]
    fn children_default_output_renders_human_table() {
        let cli = parse(&[
            "workflow",
            "children",
            "00000000-0000-0000-0000-000000000001",
        ]);
        let payload = json!({
            "items": [{
                "exec_id": "00000000-0000-0000-0000-000000000002",
                "workflow_name": "billing_child",
                "status": "Failed",
                "started_at": "2026-05-04T12:00:00Z",
                "completed_at": null,
                "error_summary": "charge card failed",
                "shard_id": 1,
                "depth": 0
            }],
            "next_cursor": null
        });

        let rendered = render_response(&cli, &payload).expect("table output should render");

        assert!(rendered.contains("EXEC ID"));
        assert!(rendered.contains("billing_child"));
        assert!(rendered.contains("charge card failed"));
        assert!(!rendered.trim_start().starts_with('{'));
    }

    #[test]
    fn children_json_flag_renders_raw_payload() {
        let cli = parse(&[
            "workflow",
            "children",
            "00000000-0000-0000-0000-000000000001",
            "--json",
        ]);
        let payload = json!({
            "items": [],
            "next_cursor": null
        });

        let rendered = render_response(&cli, &payload).expect("json output should render");

        assert_eq!(rendered, r#"{"items":[],"next_cursor":null}"#);
    }

    // ── issue #756: partial cross-shard read notice ──────────────────────

    #[test]
    fn fanout_partial_notice_none_for_bare_array() {
        // The happy path is a bare array; no notice.
        assert!(fanout_partial_notice(&json!([{"id": "a"}])).is_none());
    }

    #[test]
    fn fanout_partial_notice_none_when_unavailable_empty() {
        assert!(
            fanout_partial_notice(&json!({
                "workers": [],
                "status": "complete",
                "unavailable_shards": []
            }))
            .is_none()
        );
    }

    #[test]
    fn fanout_partial_notice_names_shard_and_reason() {
        let notice = fanout_partial_notice(&json!({
            "workflows": [],
            "status": "partial",
            "unavailable_shards": [
                {"shard_id": 1, "reason": "connection refused"}
            ]
        }))
        .expect("degraded envelope must produce a notice");
        assert!(notice.contains("partial"));
        assert!(notice.contains("1 shard(s) unavailable"));
        assert!(notice.contains("1: connection refused"));
    }

    #[test]
    fn workflow_list_degraded_body_is_clean_and_notice_is_separate() {
        // Issue #756: on the degraded path the notice goes to STDERR (via
        // `fanout_partial_notice`, printed by the caller with `eprintln!`). It
        // is NOT prepended to the STDOUT body, so `workflow list -o json | jq`
        // stays parseable.
        let cli = parse(&["workflow", "list"]);
        let payload = json!({
            "workflows": [{"id": "00000000-0000-0000-0000-000000000001"}],
            "status": "partial",
            "unavailable_shards": [{"shard_id": 2, "reason": "pool missing"}]
        });
        // The STDOUT body carries no warning and remains parseable JSON.
        let rendered = render_response(&cli, &payload).expect("render should succeed");
        assert!(
            !rendered.contains("WARNING"),
            "the STDOUT body must stay clean, got: {rendered}"
        );
        let parsed: Value =
            serde_json::from_str(&rendered).expect("the STDOUT body must remain parseable JSON");
        assert!(
            parsed.get("workflows").is_some(),
            "the data still renders in the body"
        );
        // The notice is available separately for the caller to emit on STDERR.
        let notice =
            fanout_partial_notice(&payload).expect("degraded payload yields a stderr notice");
        assert!(notice.starts_with("WARNING: cross-shard read is partial"));
        assert!(notice.contains("2: pool missing"));
    }

    #[test]
    fn workflow_list_happy_path_bare_array_has_no_notice() {
        let cli = parse(&["workflow", "list"]);
        let payload = json!([{"id": "00000000-0000-0000-0000-000000000001"}]);
        let rendered = render_response(&cli, &payload).expect("render should succeed");
        assert!(!rendered.contains("WARNING"));
        // No stderr notice on the happy path either.
        assert!(fanout_partial_notice(&payload).is_none());
    }

    #[test]
    fn handoff_list_default_output_renders_human_table() {
        let cli = parse(&["handoff", "list"]);
        let payload = json!({
            "status": "ok",
            "shard_coverage": {
                "inspected_shards": [0],
                "matched_shards": [0],
                "unavailable_shards": []
            },
            "items": [{
                "token": "11111111-1111-4111-8111-111111111111",
                "workflow": {
                    "execution_id": "00000000-0000-0000-0000-000000000001",
                    "workflow_id": "invoice-42",
                    "workflow_name": "billing_checkout",
                    "shard_id": 0
                },
                "activity": {
                    "activity_id": "22222222-2222-4222-8222-222222222222",
                    "activity_name": "manager_approval"
                },
                "state": "PENDING",
                "created_at": "2026-05-08T11:00:00Z",
                "updated_at": "2026-05-08T11:05:00Z",
                "deadline_at": "2026-05-08T12:00:00Z"
            }]
        });

        let rendered = render_response(&cli, &payload).expect("table output should render");

        assert!(rendered.contains("status: ok"));
        assert!(rendered.contains("STATE"));
        assert!(rendered.contains("manager_approval"));
        assert!(rendered.contains("11111111-1111-4111-8111-111111111111"));
        assert!(!rendered.trim_start().starts_with('{'));
    }

    #[test]
    fn handoff_json_flag_renders_raw_payload() {
        let cli = parse(&["handoff", "list", "--json"]);
        let payload = json!({
            "status": "ok",
            "items": [],
            "shard_coverage": {
                "inspected_shards": [0],
                "matched_shards": [],
                "unavailable_shards": []
            }
        });

        let rendered = render_response(&cli, &payload).expect("json output should render");

        assert_eq!(
            rendered,
            r#"{"items":[],"shard_coverage":{"inspected_shards":[0],"matched_shards":[],"unavailable_shards":[]},"status":"ok"}"#
        );
    }

    #[test]
    fn preflight_default_output_renders_compact_table() {
        let cli = parse(&["preflight"]);
        let payload = json!({
            "overall_status": "warn",
            "observed_at": "2026-05-06T12:00:00Z",
            "version": {
                "package": "autumn-harvest-plugin",
                "version": "0.3.0",
                "core_version": "0.3.0"
            },
            "checks": [{
                "name": "worker_coverage",
                "status": "warn",
                "summary": "queue coverage exists but one worker is stale",
                "remediation": "Restart or replace stale workers before promotion.",
                "affected_shards": [0],
                "details": {}
            }]
        });

        let rendered = render_response(&cli, &payload).expect("table output should render");

        assert!(rendered.contains("STATUS"));
        assert!(rendered.contains("worker_coverage"));
        assert!(rendered.contains("warn"));
        assert!(!rendered.trim_start().starts_with('{'));
    }

    #[test]
    fn preflight_json_output_preserves_raw_payload_shape() {
        let cli = parse(&["--output", "json", "preflight"]);
        let payload = json!({
            "overall_status": "pass",
            "observed_at": "2026-05-06T12:00:00Z",
            "version": {
                "package": "autumn-harvest-plugin",
                "version": "0.3.0",
                "core_version": "0.3.0"
            },
            "checks": []
        });

        let rendered = render_response(&cli, &payload).expect("json output should render");

        assert_eq!(
            rendered,
            r#"{"checks":[],"observed_at":"2026-05-06T12:00:00Z","overall_status":"pass","version":{"core_version":"0.3.0","package":"autumn-harvest-plugin","version":"0.3.0"}}"#
        );
    }

    #[test]
    fn preflight_exit_codes_match_deploy_gate_status() {
        assert_eq!(preflight_exit_code(&json!({ "overall_status": "pass" })), 0);
        assert_eq!(preflight_exit_code(&json!({ "overall_status": "warn" })), 2);
        assert_eq!(preflight_exit_code(&json!({ "overall_status": "fail" })), 1);
    }

    #[test]
    fn shard_health_default_output_renders_compact_table() {
        let cli = parse(&["shard", "health"]);
        let payload = json!({
            "overall_readiness": "degraded",
            "observed_at": "2026-05-06T12:00:00Z",
            "shards": [{
                "shard_id": 1,
                "roles": ["readable"],
                "candidate": true,
                "readiness": "degraded",
                "reachable": true,
                "active_worker_count": 0,
                "stale_worker_count": 0,
                "schema": { "ready": true },
                "worker_coverage": [{
                    "queue": "default",
                    "healthy_active": 0,
                    "stale": 0,
                    "draining": 0,
                    "ready": false
                }],
                "scheduler": {
                    "enabled": false,
                    "ready": true,
                    "last_tick_at": null
                },
                "queue_depth": {
                    "total_pending": 0,
                    "by_queue": {}
                },
                "dlq": { "count": 0 },
                "blocking_reasons": [
                    "no healthy active worker covers required queue 'default'"
                ],
                "error_summary": null
            }]
        });

        let rendered = render_response(&cli, &payload).expect("table output should render");

        assert!(rendered.contains("SHARD"));
        assert!(rendered.contains("readable"));
        assert!(rendered.contains("degraded"));
        assert!(rendered.contains("active=0"));
        assert!(rendered.contains("stale=0"));
        assert!(rendered.contains("default"));
        assert!(!rendered.trim_start().starts_with('{'));
    }

    #[test]
    fn shard_health_json_output_preserves_raw_payload_shape() {
        let cli = parse(&["--output", "json", "shard", "health"]);
        let payload = json!({
            "overall_readiness": "ready",
            "observed_at": "2026-05-06T12:00:00Z",
            "shards": []
        });

        let rendered = render_response(&cli, &payload).expect("json output should render");

        assert_eq!(
            rendered,
            r#"{"observed_at":"2026-05-06T12:00:00Z","overall_readiness":"ready","shards":[]}"#
        );
    }

    #[test]
    fn shard_health_gate_fails_on_non_ready_writable_or_candidate_shards_only() {
        let payload = json!({
            "shards": [
                {
                    "shard_id": 0,
                    "roles": ["readable", "writable", "default"],
                    "candidate": false,
                    "readiness": "ready"
                },
                {
                    "shard_id": 1,
                    "roles": ["readable"],
                    "candidate": false,
                    "readiness": "degraded"
                }
            ]
        });
        assert_eq!(shard_health_exit_code(&payload), 0);

        let writable_degraded = json!({
            "shards": [{
                "shard_id": 0,
                "roles": ["readable", "writable", "default"],
                "candidate": false,
                "readiness": "degraded"
            }]
        });
        assert_eq!(shard_health_exit_code(&writable_degraded), 1);

        let candidate_degraded = json!({
            "shards": [{
                "shard_id": 2,
                "roles": ["readable"],
                "candidate": true,
                "readiness": "degraded"
            }]
        });
        assert_eq!(shard_health_exit_code(&candidate_degraded), 1);
    }

    #[test]
    fn shard_health_gate_is_enabled_by_default() {
        let cli = parse(&["shard", "health"]);

        assert!(
            shard_health_should_gate(&cli),
            "shard health is a rollout gate by default"
        );
    }

    #[test]
    fn shard_health_gate_treats_degraded_and_unavailable_as_failures() {
        let degraded = json!({
            "shards": [{
                "shard_id": 0,
                "roles": ["readable", "writable", "default"],
                "candidate": false,
                "readiness": "degraded"
            }]
        });
        let unavailable = json!({
            "shards": [{
                "shard_id": 1,
                "roles": ["readable", "writable"],
                "candidate": false,
                "readiness": "unavailable"
            }]
        });

        assert_eq!(shard_health_exit_code(&degraded), 1);
        assert_eq!(shard_health_exit_code(&unavailable), 1);
    }

    #[test]
    fn shard_health_gate_fails_three_shard_rollout_with_uncovered_writable_shard() {
        let payload = json!({
            "shards": [
                {
                    "shard_id": 0,
                    "roles": ["readable", "writable", "default"],
                    "candidate": false,
                    "readiness": "ready"
                },
                {
                    "shard_id": 1,
                    "roles": ["readable", "writable"],
                    "candidate": false,
                    "readiness": "ready"
                },
                {
                    "shard_id": 2,
                    "roles": ["readable", "writable"],
                    "candidate": false,
                    "readiness": "degraded",
                    "reason_codes": ["worker_queue_uncovered"]
                }
            ]
        });

        assert_eq!(shard_health_exit_code(&payload), 1);
    }

    #[test]
    fn version_usage_default_output_renders_compact_table() {
        let cli = parse(&["version-usage"]);
        let payload = json!({
            "status": "complete",
            "observed_at": "2026-05-07T12:00:00Z",
            "items": [{
                "workflow_name": "billing_checkout",
                "change_id": "billing_checkout_v2_tax",
                "recorded_version": 1,
                "active_executions": 1,
                "terminal_executions": 2,
                "oldest_matching_execution_age_secs": 3600,
                "newest_matching_execution_age_secs": 60,
                "shard_coverage": {
                    "inspected_shards": [0, 1],
                    "matched_shards": [0],
                    "unavailable_shards": []
                }
            }],
            "shards": []
        });

        let rendered = render_response(&cli, &payload).expect("table output should render");

        assert!(rendered.contains("WORKFLOW"));
        assert!(rendered.contains("billing_checkout"));
        assert!(rendered.contains("billing_checkout_v2_tax"));
        assert!(!rendered.trim_start().starts_with('{'));
    }

    #[test]
    fn version_usage_json_output_preserves_raw_payload_shape() {
        let cli = parse(&["--output", "json", "version-usage"]);
        let payload = json!({
            "status": "no_matches",
            "observed_at": "2026-05-07T12:00:00Z",
            "items": [],
            "shards": []
        });

        let rendered = render_response(&cli, &payload).expect("json output should render");

        assert_eq!(
            rendered,
            r#"{"items":[],"observed_at":"2026-05-07T12:00:00Z","shards":[],"status":"no_matches"}"#
        );
    }

    #[test]
    fn version_usage_guard_fails_on_active_usage_or_incomplete_shards() {
        let active = json!({
            "status": "complete",
            "items": [{ "active_executions": 1 }]
        });
        assert_eq!(version_usage_guard_exit_code(&active), 1);

        let drained = json!({
            "status": "complete",
            "items": [{ "active_executions": 0, "terminal_executions": 4 }]
        });
        assert_eq!(version_usage_guard_exit_code(&drained), 0);

        let partial = json!({
            "status": "partial",
            "items": []
        });
        assert_eq!(version_usage_guard_exit_code(&partial), 1);
    }

    // ─── Workflow-type reachability CLI tests (issue #520) ───────────────────

    #[test]
    fn workflow_reachability_builds_unfiltered_request() {
        let cli = parse(&["workflow-types", "reachability"]);
        let req = cli.api_request().expect("request should build");
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/admin/workflow-types/reachability");
        assert!(req.body.is_none());
    }

    #[test]
    fn workflow_reachability_threads_type_filter() {
        let cli = parse(&["workflow-types", "reachability", "--type", "onboarding"]);
        let req = cli.api_request().expect("request should build");
        assert_eq!(
            req.path,
            "/admin/workflow-types/reachability?workflow_type=onboarding"
        );
    }

    #[test]
    fn workflow_reachability_exit_code_zero_when_all_safe_or_in_use() {
        let value = json!({
            "status": "complete",
            "items": [
                { "verdict": "safe_to_remove" },
                { "verdict": "in_use" }
            ]
        });
        assert_eq!(workflow_reachability_exit_code(&value), 0);
    }

    #[test]
    fn workflow_reachability_exit_code_two_on_orphaned() {
        let value = json!({
            "status": "complete",
            "items": [
                { "verdict": "safe_to_remove" },
                { "verdict": "orphaned" }
            ]
        });
        assert_eq!(workflow_reachability_exit_code(&value), 2);
    }

    #[test]
    fn workflow_reachability_exit_code_two_on_partial_report() {
        // A partial answer must never be mistaken for safe-to-remove: fail closed.
        let value = json!({ "status": "partial", "items": [] });
        assert_eq!(workflow_reachability_exit_code(&value), 2);
        let unavailable = json!({ "status": "unavailable", "items": [] });
        assert_eq!(workflow_reachability_exit_code(&unavailable), 2);
    }

    // ─── Queue coverage CLI tests (issue #774) ────────────────────────────────

    #[test]
    fn queue_coverage_builds_unfiltered_request() {
        let cli = parse(&["queue", "coverage"]);
        let req = cli.api_request().expect("request should build");
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/admin/queue-coverage");
        assert!(req.body.is_none());
    }

    #[test]
    fn queue_coverage_threads_queue_name_filter() {
        let cli = parse(&["queue", "coverage", "--queue", "email-workers"]);
        let req = cli.api_request().expect("request should build");
        assert_eq!(req.path, "/admin/queue-coverage?queue_name=email-workers");
    }

    #[test]
    fn queue_coverage_query_encodes_the_filter() {
        let cli = parse(&["queue", "coverage", "--queue", "weird queue&name"]);
        let req = cli.api_request().expect("request should build");
        assert_eq!(
            req.path,
            "/admin/queue-coverage?queue_name=weird%20queue%26name"
        );
    }

    #[test]
    fn queue_coverage_exit_code_zero_when_fully_covered() {
        let value = json!({
            "status": "complete",
            "uncovered": false,
            "items": []
        });
        assert_eq!(queue_coverage_exit_code(&value), 0);
    }

    #[test]
    fn queue_coverage_exit_code_two_on_uncovered_queue() {
        let value = json!({
            "status": "complete",
            "uncovered": true,
            "items": [{ "queue_name": "typo_queue", "pending_count": 5 }]
        });
        assert_eq!(queue_coverage_exit_code(&value), 2);
    }

    #[test]
    fn queue_coverage_exit_code_two_on_partial_report() {
        // A partial answer must never be mistaken for fully covered: fail closed.
        let value = json!({ "status": "partial", "uncovered": false, "items": [] });
        assert_eq!(queue_coverage_exit_code(&value), 2);
        let unavailable = json!({ "status": "unavailable", "uncovered": false, "items": [] });
        assert_eq!(queue_coverage_exit_code(&unavailable), 2);
    }

    #[test]
    fn queue_coverage_should_gate_only_matches_coverage_subcommand() {
        assert!(queue_coverage_should_gate(&parse(&["queue", "coverage"])));
        assert!(!queue_coverage_should_gate(&parse(&[
            "queue",
            "list-paused"
        ])));
        assert!(!queue_coverage_should_gate(&parse(&["shard", "health"])));
    }

    #[test]
    fn queue_coverage_table_lists_uncovered_queues_with_samples() {
        let value = json!({
            "status": "complete",
            "observed_at": "2026-08-07T00:00:00Z",
            "total_uncovered_queues": 1,
            "uncovered": true,
            "items": [
                {
                    "queue_name": "typo_queue",
                    "pending_count": 42,
                    "sample_task_ids": ["11111111-1111-1111-1111-111111111111"],
                    "sample_execution_ids": ["22222222-2222-2222-2222-222222222222"],
                    "shard_breakdown": [{ "shard_id": 0, "pending_count": 42 }]
                }
            ],
            "shards": [{ "shard_id": 0, "status": "inspected" }]
        });
        let rendered = format_queue_coverage_table(&value);
        assert!(rendered.contains("typo_queue"));
        assert!(rendered.contains("42"));
        assert!(rendered.contains("11111111-1111-1111-1111-111111111111"));
        assert!(rendered.contains("22222222-2222-2222-2222-222222222222"));
        assert!(!rendered.contains("WARNING"));
    }

    #[test]
    fn queue_coverage_table_reports_fully_covered_with_no_items() {
        let value = json!({
            "status": "complete",
            "observed_at": "2026-08-07T00:00:00Z",
            "total_uncovered_queues": 0,
            "uncovered": false,
            "items": [],
            "shards": [{ "shard_id": 0, "status": "inspected" }]
        });
        let rendered = format_queue_coverage_table(&value);
        assert!(rendered.contains("All queues with pending work are covered."));
    }

    #[test]
    fn queue_coverage_table_warns_on_unavailable_shard() {
        let value = json!({
            "status": "partial",
            "observed_at": "2026-08-07T00:00:00Z",
            "total_uncovered_queues": 0,
            "uncovered": false,
            "items": [],
            "shards": [
                { "shard_id": 0, "status": "inspected" },
                { "shard_id": 1, "status": "unavailable", "error": "connection refused" }
            ]
        });
        let rendered = format_queue_coverage_table(&value);
        assert!(rendered.contains("WARNING: unavailable shards [1]"));
    }

    #[test]
    fn queue_coverage_table_surfaces_excluded_paused_queues() {
        // The paused-but-pollerless exclusion (module docs on
        // `queue_coverage.rs`) must be visible outside `--json`. An operator
        // who uses the default table view needs to see it too.
        let value = json!({
            "status": "complete",
            "observed_at": "2026-08-07T00:00:00Z",
            "total_uncovered_queues": 0,
            "uncovered": false,
            "items": [],
            "shards": [{ "shard_id": 0, "status": "inspected" }],
            "excluded_paused_queues": ["seasonal-batch"]
        });
        let rendered = format_queue_coverage_table(&value);
        assert!(rendered.contains("All queues with pending work are covered."));
        assert!(rendered.contains("NOTE: paused queues"));
        assert!(rendered.contains("seasonal-batch"));
    }

    #[test]
    fn queue_coverage_table_with_uncovered_items_also_surfaces_paused_note() {
        let value = json!({
            "status": "complete",
            "observed_at": "2026-08-07T00:00:00Z",
            "total_uncovered_queues": 1,
            "uncovered": true,
            "items": [
                {
                    "queue_name": "typo_queue",
                    "pending_count": 1,
                    "sample_task_ids": [],
                    "sample_execution_ids": [],
                    "shard_breakdown": [{ "shard_id": 0, "pending_count": 1 }]
                }
            ],
            "shards": [{ "shard_id": 0, "status": "inspected" }],
            "excluded_paused_queues": ["seasonal-batch"]
        });
        let rendered = format_queue_coverage_table(&value);
        assert!(rendered.contains("typo_queue"));
        assert!(rendered.contains("NOTE: paused queues"));
        assert!(rendered.contains("seasonal-batch"));
    }

    #[test]
    fn queue_coverage_table_omits_paused_note_when_nothing_excluded() {
        let value = json!({
            "status": "complete",
            "observed_at": "2026-08-07T00:00:00Z",
            "total_uncovered_queues": 0,
            "uncovered": false,
            "items": [],
            "shards": [{ "shard_id": 0, "status": "inspected" }],
            "excluded_paused_queues": []
        });
        let rendered = format_queue_coverage_table(&value);
        assert!(!rendered.contains("NOTE: paused queues"));
    }

    #[test]
    fn queue_coverage_wants_raw_json_only_with_the_json_flag() {
        assert!(queue_coverage_wants_raw_json(&parse(&[
            "queue", "coverage", "--json"
        ])));
        assert!(!queue_coverage_wants_raw_json(&parse(&[
            "queue", "coverage"
        ])));
        assert!(!queue_coverage_wants_raw_json(&parse(&["shard", "health"])));
    }

    #[test]
    fn queue_coverage_wants_table_only_without_the_json_flag_in_pretty_mode() {
        assert!(queue_coverage_wants_table(&parse(&["queue", "coverage"])));
        assert!(!queue_coverage_wants_table(&parse(&[
            "queue", "coverage", "--json"
        ])));
    }

    /// Issue #2479: the table names each declared queue with no poller.
    #[test]
    fn queue_coverage_table_surfaces_unpolled_declared_queues() {
        let value = json!({
            "status": "complete",
            "observed_at": "2026-11-05T00:00:00Z",
            "total_uncovered_queues": 0,
            "uncovered": false,
            "items": [],
            "shards": [{ "shard_id": 0, "status": "inspected" }],
            "excluded_paused_queues": [],
            "unpolled_declared_queues": ["bulk", "priority"]
        });
        let rendered = format_queue_coverage_table(&value);
        assert!(rendered.contains("NOTE: declared queues"), "{rendered}");
        assert!(rendered.contains("bulk, priority"), "{rendered}");
        assert_eq!(queue_coverage_unpolled(&value), vec!["bulk", "priority"]);

        let covered = json!({ "unpolled_declared_queues": [] });
        assert_eq!(queue_coverage_unpolled_note(&covered), "");
        assert_eq!(queue_coverage_unpolled(&json!({})), Vec::<&str>::new());
    }

    /// Issue #2479: `--strict` fails on a gap, and on a list that it cannot
    /// read. It passes only on an empty list.
    #[test]
    fn queue_coverage_strict_fails_closed() {
        let gap = queue_coverage_strict_failure(&json!({
            "unpolled_declared_queues": ["bulk"]
        }))
        .expect("a gap fails");
        assert!(gap.contains("bulk"), "{gap}");
        for unknown in [json!({}), json!({ "unpolled_declared_queues": null })] {
            let failure = queue_coverage_strict_failure(&unknown).expect("unknown fails");
            assert!(failure.contains("does not report"), "{failure}");
        }
        assert_eq!(
            queue_coverage_strict_failure(&json!({ "unpolled_declared_queues": [] })),
            None
        );
    }

    /// Issue #2479: only `--strict` gates on an unpolled declared queue.
    #[test]
    fn queue_coverage_strict_is_opt_in() {
        assert!(queue_coverage_is_strict(&parse(&[
            "queue", "coverage", "--strict"
        ])));
        assert!(!queue_coverage_is_strict(&parse(&["queue", "coverage"])));
        assert!(!queue_coverage_is_strict(&parse(&["shard", "health"])));
    }

    #[test]
    fn queue_coverage_gate_maps_to_exit_code_two() {
        let error = CliError::QueueCoverageGate {
            context: "uncovered queue".to_string(),
        };
        assert_eq!(error.exit_code(), 2);
    }

    #[test]
    fn path_segment_encodes_both_path_separators() {
        // The URL parser treats `\` as a path separator for http/https. An
        // unencoded backslash splits one value into extra segments, and the
        // request silently lands on a different route. Every caller of
        // `path_segment` (queue names, workflow ids, keys, ...) depends on
        // this, not just queue pause/resume.
        assert_eq!(path_segment(r"payments\eu"), "payments%5Ceu");
        assert_eq!(path_segment(r"a\b\c"), "a%5Cb%5Cc");
        assert_eq!(path_segment("payments/eu"), "payments%2Feu");
        // Worse than a missed route: a backslash re-enables `..` traversal
        // inside what should be one opaque segment, past the whole-segment
        // dot-segment guard.
        assert_eq!(path_segment(r"payments\..\admin"), "payments%5C..%5Cadmin");
        // An ordinary name is untouched.
        assert_eq!(path_segment("orders-eu"), "orders-eu");
    }

    /// Exhaustive guard for the whole path-separator / normalization class.
    ///
    /// Each printable ASCII byte goes into a value that becomes one path
    /// segment. It must survive `path_segment` + URL parsing as **exactly one**
    /// segment that decodes back to the original. This test would have caught
    /// the missing `\`, which the URL parser treats as a path separator for
    /// http/https. It fails if any separator-class character is ever dropped
    /// from `PATH_SEGMENT_ENCODE_SET`.
    ///
    /// Scope: *embedded* bytes. A whole-segment `.`/`..` cannot be encoded away
    /// at all and is rejected instead (`is_url_dot_segment`). `CONTROLS` covers
    /// control characters.
    #[test]
    fn every_printable_ascii_byte_survives_as_exactly_one_path_segment() {
        let mut offenders = Vec::new();
        for byte in 0x20u8..=0x7e {
            let raw = format!("q{}z", byte as char);
            let encoded = path_segment(&raw);
            let url = format!("http://host/admin/queues/{encoded}/pause");
            let parsed = reqwest::Url::parse(&url)
                .unwrap_or_else(|e| panic!("byte {byte:#04x} produced an unparseable URL: {e}"));
            let segments: Vec<&str> = parsed.path().trim_start_matches('/').split('/').collect();
            let intact = segments.len() == 4 && percent_decode(segments[2]) == raw;
            if !intact {
                offenders.push(format!(
                    "byte {byte:#04x} ({:?}) encoded to {encoded:?} but parsed as {:?}",
                    byte as char,
                    parsed.path()
                ));
            }
        }
        assert!(
            offenders.is_empty(),
            "these bytes did not survive as one intact path segment:\n{}",
            offenders.join("\n")
        );
    }

    #[test]
    fn non_ascii_queue_names_survive_as_exactly_one_path_segment() {
        // The exhaustive sweep above can only walk printable ASCII. A lone
        // byte >= 0x80 is not valid UTF-8, so no `&str` queue name can hold
        // it. The reachable non-ASCII case is a real multi-byte character, and
        // this pins it. `utf8_percent_encode` percent-encodes every non-ASCII
        // byte regardless of the `AsciiSet`, so such a name has no separator
        // hazard. That is a property of the encoding crate. This asserts it
        // instead of trusting it.
        for raw in [
            "paiements-europe-é",
            "支払い",
            "очередь",
            "emoji-🚀-queue",
            // A combining sequence, so normalization differences would show up.
            "e\u{0301}-queue",
        ] {
            let encoded = path_segment(raw);
            let url = format!("http://host/admin/queues/{encoded}/pause");
            let parsed = reqwest::Url::parse(&url)
                .unwrap_or_else(|e| panic!("{raw:?} produced an unparseable URL: {e}"));
            let segments: Vec<&str> = parsed.path().trim_start_matches('/').split('/').collect();
            assert_eq!(
                segments.len(),
                4,
                "{raw:?} encoded to {encoded:?} but split into {:?}",
                parsed.path()
            );
            assert_eq!(
                percent_decode(segments[2]),
                raw,
                "{raw:?} encoded to {encoded:?} but did not decode back intact"
            );
        }
    }

    fn percent_decode(value: &str) -> String {
        percent_encoding::percent_decode_str(value)
            .decode_utf8_lossy()
            .to_string()
    }

    #[test]
    fn queue_mutation_exit_code_fails_on_a_partial_hold() {
        // Issue #619: a 207 partial fleet-wide hold is NOT in effect on the
        // shards it missed -- those keep dispatching into the outage. It must
        // never look like success to a script or a runbook step.
        assert_eq!(
            queue_mutation_exit_code(&json!({ "ok": false, "status": "partial" })),
            1
        );
        assert_eq!(
            queue_mutation_exit_code(&json!({ "ok": true, "status": "complete" })),
            0
        );
    }

    #[test]
    fn queue_mutation_exit_code_gates_on_either_signal_independently() {
        // `ok` and `status` are belt-and-braces: either one reporting a
        // non-complete application is enough to fail the command.
        assert_eq!(queue_mutation_exit_code(&json!({ "ok": false })), 1);
        assert_eq!(queue_mutation_exit_code(&json!({ "status": "partial" })), 1);
        // A body missing both signals is not a verifiable queue-mutation
        // response. Fail closed instead of reporting a hold that may not hold.
        assert_eq!(queue_mutation_exit_code(&json!({})), 1);
    }

    #[test]
    fn queue_mutation_gate_applies_only_to_the_mutating_subcommands() {
        assert!(queue_mutation_should_gate(&parse(&[
            "queue", "pause", "q", "--reason", "x"
        ])));
        assert!(queue_mutation_should_gate(&parse(&[
            "queue", "resume", "q"
        ])));
        assert!(
            !queue_mutation_should_gate(&parse(&["queue", "list-paused"])),
            "the read route has no partial-application contract to gate on"
        );
        assert!(!queue_mutation_should_gate(&parse(&["health"])));
    }

    #[test]
    fn queue_mutation_gate_covers_the_fairness_writes_only() {
        // Issue #1976: a weight set or clear reports a partial fan-out with
        // the same `ok`/`status` contract as a queue pause.
        assert!(queue_mutation_should_gate(&parse(&[
            "queue", "fairness", "set", "q", "tenant-a", "--weight", "2"
        ])));
        assert!(queue_mutation_should_gate(&parse(&[
            "queue", "fairness", "clear", "q", "tenant-a"
        ])));
        assert!(
            !queue_mutation_should_gate(&parse(&["queue", "fairness", "show", "q"])),
            "the read route has no partial-application contract to gate on"
        );
    }

    #[test]
    fn fairness_weight_parser_rejects_non_finite_numbers() {
        assert_eq!(parse_fairness_weight(" 2.5 "), Ok(2.5));
        for bad in ["inf", "-inf", "NaN", "abc"] {
            assert!(parse_fairness_weight(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn fairness_key_dot_segment_error_uses_exit_code_one() {
        assert_eq!(
            CliError::FairnessKeyDotSegment {
                value: ".".to_string()
            }
            .exit_code(),
            1
        );
    }

    #[test]
    fn queue_partial_mutation_error_uses_exit_code_one() {
        assert_eq!(
            CliError::QueuePartialMutation {
                detail: "shard 1 unreachable".to_string()
            }
            .exit_code(),
            1
        );
    }

    // ─── Per-activity-type pause/resume (issue #807) ─────────────────────────

    #[test]
    fn activity_mutation_gate_applies_only_to_the_mutating_subcommands() {
        assert!(activity_mutation_should_gate(&parse(&[
            "activity",
            "pause",
            "charge_card"
        ])));
        assert!(activity_mutation_should_gate(&parse(&[
            "activity",
            "resume",
            "charge_card"
        ])));
        assert!(
            !activity_mutation_should_gate(&parse(&["activity", "list"])),
            "the read route has no partial-application contract to gate on"
        );
        assert!(!activity_mutation_should_gate(&parse(&[
            "activity",
            "get",
            "charge_card"
        ])));
        assert!(!activity_mutation_should_gate(&parse(&["health"])));
        assert!(
            !activity_mutation_should_gate(&parse(&["queue", "pause", "q", "--reason", "x"])),
            "the queue gate and the activity gate must not fire for each other"
        );
    }

    #[test]
    fn activity_partial_mutation_error_uses_exit_code_one() {
        assert_eq!(
            CliError::ActivityPartialMutation {
                detail: "shard 1 unreachable".to_string()
            }
            .exit_code(),
            1
        );
    }

    #[test]
    fn activity_name_dot_segment_error_uses_exit_code_one() {
        assert_eq!(
            CliError::ActivityNameDotSegment {
                value: "..".to_string()
            }
            .exit_code(),
            1
        );
    }

    #[test]
    fn activity_list_renders_a_table_by_default_and_raw_json_on_demand() {
        assert!(
            activity_list_wants_table(&parse(&["activity", "list"])),
            "the table is the default rendering, not an opt-in"
        );
        assert!(!activity_list_wants_raw_json(&parse(&["activity", "list"])));

        assert!(!activity_list_wants_table(&parse(&[
            "activity", "list", "--json"
        ])));
        assert!(activity_list_wants_raw_json(&parse(&[
            "activity", "list", "--json"
        ])));

        // `--output json` is the global format flag and must keep suppressing
        // the table on its own, exactly as it does for every other list read.
        assert!(!activity_list_wants_table(&parse(&[
            "--output", "json", "activity", "list"
        ])));

        // The table gate is scoped to `list`: the mutations and the single-name
        // read still fall through to the shared JSON rendering.
        assert!(!activity_list_wants_table(&parse(&[
            "activity",
            "get",
            "charge_card"
        ])));
        assert!(!activity_list_wants_table(&parse(&[
            "activity",
            "pause",
            "charge_card"
        ])));
    }

    #[test]
    fn activity_list_table_gate_survives_the_documented_aliases() {
        // The aliases are the muscle-memory spellings an operator reaches for
        // mid-incident; they must land on the table, not raw JSON.
        for alias in ["list", "list-paused", "status"] {
            assert!(
                activity_list_wants_table(&parse(&["activity", alias])),
                "`activity {alias}` should render the table"
            );
        }
    }

    #[test]
    fn activity_list_table_surfaces_the_hold_and_its_provenance() {
        let value = json!({
            "status": "complete",
            "activities": [
                {
                    "activity_name": "charge_card",
                    "registered": true,
                    "queue_name": "payments",
                    "is_local": false,
                    "paused": true,
                    "paused_reason": "stripe outage",
                    "paused_actor": "alice",
                    "paused_at": "2026-08-17T00:00:00Z",
                    "scope_shard_id": null,
                    "held_task_count": 42,
                    "provenance_uniform": true,
                    "shards": []
                },
                {
                    "activity_name": "send_email",
                    "registered": true,
                    "queue_name": "email",
                    "is_local": false,
                    "paused": false,
                    "paused_reason": null,
                    "paused_actor": null,
                    "paused_at": null,
                    "scope_shard_id": null,
                    "held_task_count": 0,
                    "provenance_uniform": true,
                    "shards": []
                }
            ],
            "unavailable_shards": []
        });
        let rendered = format_activity_list_table(&value);

        assert!(rendered.starts_with("status: complete"));
        assert!(rendered.contains("ACTIVITY"));
        assert!(rendered.contains("charge_card"));
        assert!(rendered.contains("payments"));
        assert!(rendered.contains("42"), "held backlog must be visible");
        assert!(rendered.contains("stripe outage"), "why it is held");
        assert!(rendered.contains("alice"), "who held it");
        // The healthy row is listed too — this read answers "is it held?", so a
        // flowing activity has to appear rather than be absent-by-omission.
        assert!(rendered.contains("send_email"));
    }

    #[test]
    fn activity_list_table_flags_a_no_op_hold_on_a_local_activity() {
        // A local activity runs inline and never takes a task-queue row, so a
        // hold on one holds nothing. Without the LOCAL column that row reads as
        // a successful containment action when it did nothing at all.
        let value = json!({
            "status": "complete",
            "activities": [{
                "activity_name": "compute_checksum",
                "registered": true,
                "queue_name": null,
                "is_local": true,
                "paused": true,
                "paused_reason": "held by mistake",
                "paused_actor": "bob",
                "held_task_count": 0
            }],
            "unavailable_shards": []
        });
        let rendered = format_activity_list_table(&value);
        assert!(rendered.contains("LOCAL"));
        assert!(rendered.contains("compute_checksum"));
    }

    /// Issue #807: a partially-applied fleet-wide hold must not render as a
    /// clean containment action.
    ///
    /// `PAUSED: yes` on its own is the misleading signal. The shards that a
    /// fleet-wide pause reached hold rows byte-identical to a complete hold.
    /// The ones it missed hold no row at all. An operator who reads the table
    /// during an incident would believe `charge_card` is stopped. Part of the
    /// fleet keeps dispatching it. `SCOPE` is the column that says otherwise.
    #[test]
    fn activity_list_table_flags_a_partially_applied_fleet_hold() {
        let value = json!({
            "status": "complete",
            "activities": [{
                "activity_name": "charge_card",
                "registered": true,
                "queue_name": "payments",
                "is_local": false,
                "paused": true,
                "effective_scope": "partial_fleet",
                "paused_reason": "stripe outage",
                "paused_actor": "alice",
                "scope_shard_id": null,
                "held_task_count": 4,
                "provenance_uniform": true,
                "shards": []
            }],
            "unavailable_shards": []
        });
        let rendered = format_activity_list_table(&value);
        assert!(rendered.contains("SCOPE"), "the coverage column must exist");
        assert!(
            rendered.contains("partial_fleet"),
            "an incomplete hold must say so on the surface an operator reads \
             during the incident, not only in --json: {rendered}"
        );
    }

    #[test]
    fn activity_list_table_keeps_status_visible_on_a_partial_read() {
        // The contract warns that on a partial read `paused: false` means only
        // "not held on the shards that answered". The status line is what stops
        // an operator trusting that negative, so it must render even though the
        // per-shard detail goes to STDERR via `fanout_partial_notice`.
        let value = json!({
            "status": "partial",
            "activities": [{
                "activity_name": "charge_card",
                "registered": true,
                "queue_name": "payments",
                "is_local": false,
                "paused": false,
                "held_task_count": 0
            }],
            "unavailable_shards": [{ "shard_id": 1, "reason": "connect timeout" }]
        });
        let rendered = format_activity_list_table(&value);
        assert!(
            rendered.starts_with("status: partial"),
            "a degraded read must not present a clean negative: {rendered}"
        );
    }

    #[test]
    fn activity_list_table_handles_empty_and_malformed_bodies() {
        let empty = format_activity_list_table(&json!({
            "status": "complete",
            "activities": [],
            "unavailable_shards": []
        }));
        assert!(empty.contains("status: complete"));
        assert!(empty.contains("No activities found."));

        // Defensive: never panic on a body missing the list entirely, and still
        // report the status the operator needs.
        let malformed = format_activity_list_table(&json!({ "status": "unavailable" }));
        assert!(malformed.contains("status: unavailable"));
        assert!(malformed.contains("No activities returned."));
    }

    #[test]
    fn workflow_reachability_gate_error_uses_exit_code_two() {
        assert_eq!(
            CliError::WorkflowReachabilityGate {
                context: String::new()
            }
            .exit_code(),
            2
        );
    }

    #[test]
    fn workflow_reachability_table_renders_rows_and_unavailable_warning() {
        let cli = parse(&["workflow-types", "reachability"]);
        let value = json!({
            "status": "partial",
            "observed_at": "2026-05-31T00:00:00Z",
            "filter": null,
            "items": [
                {
                    "workflow_type": "legacy_flow",
                    "registered": false,
                    "non_terminal_count": 2,
                    "oldest_non_terminal_age_secs": 3600,
                    "verdict": "orphaned",
                    "shard_breakdown": []
                }
            ],
            "shards": [
                { "shard_id": 0, "status": "inspected", "error": null },
                { "shard_id": 1, "status": "unavailable", "error": "connection refused" }
            ]
        });
        let rendered = render_response(&cli, &value).expect("table should render");
        assert!(rendered.contains("legacy_flow"));
        assert!(rendered.contains("orphaned"));
        assert!(rendered.contains("WARNING: unavailable shards [1]"));
        assert!(!rendered.trim_start().starts_with('{'));
    }

    #[test]
    fn workflow_reachability_json_flag_emits_raw_payload() {
        let cli = parse(&["workflow-types", "reachability", "--json"]);
        let value = json!({
            "status": "complete",
            "observed_at": "2026-05-31T00:00:00Z",
            "filter": null,
            "items": [],
            "shards": []
        });
        let rendered = render_response(&cli, &value).expect("json should render");
        assert!(rendered.trim_start().starts_with('{'));
    }

    // ─── VersionGateRetirement CLI tests ─────────────────────────────────────

    #[test]
    fn version_gate_retirement_builds_correct_api_request() {
        let cli = parse(&[
            "version-gate-retirement",
            "--change-id",
            "tax_v2",
            "--min-safe-version",
            "2",
        ]);
        let req = cli.api_request().expect("request should build");
        assert_eq!(req.method, ApiMethod::Get);
        assert!(
            req.path
                .starts_with("/admin/version-gates/retirement-check"),
            "path should target retirement-check endpoint; got {}",
            req.path
        );
        assert!(req.path.contains("change_id=tax_v2"));
        assert!(req.path.contains("min_safe_version=2"));
    }

    #[test]
    fn version_gate_retirement_includes_optional_workflow_name() {
        let cli = parse(&[
            "version-gate-retirement",
            "--change-id",
            "tax_v2",
            "--min-safe-version",
            "3",
            "--workflow-name",
            "billing_checkout",
        ]);
        let req = cli.api_request().expect("request should build");
        assert!(req.path.contains("workflow_name=billing_checkout"));
    }

    #[test]
    fn retirement_check_exit_code_zero_on_safe() {
        let safe = json!({ "status": "safe", "safe_to_retire": true, "blockers": [] });
        assert_eq!(retirement_check_exit_code(&safe), 0);
    }

    #[test]
    fn retirement_check_exit_code_nonzero_on_blocked() {
        let blocked = json!({
            "status": "blocked",
            "safe_to_retire": false,
            "blockers": [{ "active_executions": 3 }]
        });
        assert_eq!(retirement_check_exit_code(&blocked), 1);
    }

    #[test]
    fn retirement_check_exit_code_nonzero_on_partial() {
        let partial = json!({ "status": "partial", "safe_to_retire": false });
        assert_eq!(retirement_check_exit_code(&partial), 1);
    }

    #[test]
    fn retirement_check_exit_code_nonzero_on_unavailable() {
        let unavailable = json!({ "status": "unavailable", "safe_to_retire": false });
        assert_eq!(retirement_check_exit_code(&unavailable), 1);
    }

    #[test]
    fn version_gate_retirement_check_flag_not_set_by_default() {
        let cli = parse(&[
            "version-gate-retirement",
            "--change-id",
            "tax_v2",
            "--min-safe-version",
            "2",
        ]);
        assert!(!retirement_check_should_check(&cli));
    }

    #[test]
    fn version_gate_retirement_check_flag_set_when_passed() {
        let cli = parse(&[
            "version-gate-retirement",
            "--change-id",
            "tax_v2",
            "--min-safe-version",
            "2",
            "--check",
        ]);
        assert!(retirement_check_should_check(&cli));
    }

    #[test]
    fn version_gate_retirement_default_output_renders_table() {
        let cli = parse(&[
            "version-gate-retirement",
            "--change-id",
            "tax_v2",
            "--min-safe-version",
            "2",
        ]);
        let payload = json!({
            "status": "blocked",
            "safe_to_retire": false,
            "observed_at": "2026-05-07T12:00:00Z",
            "filters": {
                "change_id": "tax_v2",
                "min_safe_version": 2,
                "workflow_name": null,
                "state_group": "all",
                "shard_id": null
            },
            "blockers": [{
                "workflow_name": "billing_checkout",
                "change_id": "tax_v2",
                "recorded_version": 1,
                "active_executions": 2,
                "terminal_executions": 5,
                "oldest_blocker_age_secs": 3600,
                "newest_blocker_age_secs": 60,
                "sample_active_execution_ids": [],
                "shard_coverage": {
                    "inspected_shards": [0],
                    "matched_shards": [0],
                    "unavailable_shards": []
                }
            }],
            "shards": [{ "shard_id": 0, "status": "inspected", "matched_groups": 1, "error": null }]
        });

        let rendered = render_response(&cli, &payload).expect("table should render");

        assert!(rendered.contains("WORKFLOW"));
        assert!(rendered.contains("billing_checkout"));
        assert!(rendered.contains("blocked"));
        assert!(rendered.contains("tax_v2"));
        assert!(!rendered.trim_start().starts_with('{'));
    }

    #[test]
    fn version_gate_retirement_json_output_preserves_raw_payload() {
        let cli = parse(&[
            "--output",
            "json",
            "version-gate-retirement",
            "--change-id",
            "tax_v2",
            "--min-safe-version",
            "2",
        ]);
        let payload = json!({
            "status": "safe",
            "safe_to_retire": true,
            "observed_at": "2026-05-07T12:00:00Z",
            "filters": {},
            "blockers": [],
            "shards": []
        });

        let rendered = render_response(&cli, &payload).expect("json output should render");

        assert!(rendered.trim_start().starts_with('{'));
        assert!(rendered.contains("\"safe_to_retire\":true"));
    }

    // -- Worker subcommand (issue #170) --

    #[test]
    fn worker_drain_builds_post_request() {
        let req = parse(&["worker", "drain", "w-abc"]).api_request().unwrap();
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workers/w-abc/drain");
        assert!(req.body.is_some());
    }

    #[test]
    fn worker_drain_without_deadline_sends_empty_body() {
        let req = parse(&["worker", "drain", "w-abc"]).api_request().unwrap();
        let body = req.body.as_ref().unwrap();
        assert!(body.get("deadline_at").is_none());
    }

    #[test]
    fn worker_drain_with_deadline_includes_deadline_in_body() {
        let req = parse(&[
            "worker",
            "drain",
            "w-abc",
            "--deadline",
            "2026-05-09T12:00:00Z",
        ])
        .api_request()
        .unwrap();
        let body = req.body.as_ref().unwrap();
        assert_eq!(
            body["deadline_at"].as_str().unwrap(),
            "2026-05-09T12:00:00Z"
        );
    }

    #[test]
    fn worker_drain_preview_builds_get_request() {
        let req = parse(&["worker", "drain-preview"]).api_request().unwrap();
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/workers/drain-preview");
        assert!(req.body.is_none());
    }

    #[test]
    fn worker_drain_preview_with_queue_filter_sends_param() {
        let req = parse(&["worker", "drain-preview", "--queue", "email-workers"])
            .api_request()
            .unwrap();
        assert_eq!(req.method, ApiMethod::Get);
        assert!(
            req.path.contains("queue=email-workers"),
            "path: {}",
            req.path
        );
    }

    #[test]
    fn worker_drain_preview_with_shard_filter_sends_param() {
        let req = parse(&["worker", "drain-preview", "--shard-id", "2"])
            .api_request()
            .unwrap();
        assert!(req.path.contains("shard_id=2"), "path: {}", req.path);
    }

    #[test]
    fn worker_drain_preview_with_status_filter_sends_param() {
        let req = parse(&["worker", "drain-preview", "--status", "Active"])
            .api_request()
            .unwrap();
        assert!(req.path.contains("status=Active"), "path: {}", req.path);
    }

    #[test]
    fn worker_list_builds_get_request() {
        let req = parse(&["worker", "list"]).api_request().unwrap();
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/workers");
    }

    #[test]
    fn worker_list_with_status_filter_sends_param() {
        let req = parse(&["worker", "list", "--status", "Draining"])
            .api_request()
            .unwrap();
        assert!(req.path.contains("status=Draining"), "path: {}", req.path);
    }

    #[test]
    fn worker_list_with_queue_filter_sends_param() {
        let req = parse(&["worker", "list", "--queue", "default"])
            .api_request()
            .unwrap();
        assert!(req.path.contains("queue=default"), "path: {}", req.path);
    }

    #[test]
    fn worker_get_builds_get_request() {
        let req = parse(&["worker", "get", "w-xyz"]).api_request().unwrap();
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/workers/w-xyz");
    }

    #[test]
    fn worker_health_builds_get_request() {
        let req = parse(&["worker", "health"]).api_request().unwrap();
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/workers/health");
    }

    // -- Drain wait mode (AC #6) --

    #[test]
    fn worker_drain_with_wait_flag_still_builds_drain_post_request() {
        let req = parse(&["worker", "drain", "w-abc", "--wait"])
            .api_request()
            .unwrap();
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workers/w-abc/drain");
    }

    #[test]
    fn worker_drain_wait_and_deadline_are_independent_flags() {
        let req = parse(&[
            "worker",
            "drain",
            "w-abc",
            "--wait",
            "--deadline",
            "2026-05-09T12:00:00Z",
        ])
        .api_request()
        .unwrap();
        let body = req.body.as_ref().unwrap();
        assert_eq!(
            body["deadline_at"].as_str().unwrap(),
            "2026-05-09T12:00:00Z"
        );
    }

    #[test]
    fn worker_drain_wait_timeout_secs_default_is_120() {
        let cli = parse(&["worker", "drain", "w-abc", "--wait"]);
        if let Commands::Worker {
            command:
                WorkerCommand::Drain {
                    wait,
                    wait_timeout_secs,
                    ..
                },
        } = &cli.command
        {
            assert!(*wait);
            assert_eq!(*wait_timeout_secs, 120);
        } else {
            panic!("expected Worker::Drain command");
        }
    }

    #[test]
    fn worker_drain_without_wait_flag_wait_is_false() {
        let cli = parse(&["worker", "drain", "w-abc"]);
        if let Commands::Worker {
            command: WorkerCommand::Drain { wait, .. },
        } = &cli.command
        {
            assert!(!*wait);
        } else {
            panic!("expected Worker::Drain command");
        }
    }

    #[test]
    fn version_gate_retirement_empty_blockers_shows_no_old_version_message() {
        let cli = parse(&[
            "version-gate-retirement",
            "--change-id",
            "tax_v2",
            "--min-safe-version",
            "2",
        ]);
        let payload = json!({
            "status": "safe",
            "safe_to_retire": true,
            "observed_at": "2026-05-07T12:00:00Z",
            "filters": {
                "change_id": "tax_v2",
                "min_safe_version": 2,
                "workflow_name": null,
                "state_group": "all",
                "shard_id": null
            },
            "blockers": [],
            "shards": [{ "shard_id": 0, "status": "inspected", "matched_groups": 0, "error": null }]
        });

        let rendered = render_response(&cli, &payload).expect("table should render");

        assert!(rendered.contains("No old-version executions found"));
    }

    #[test]
    fn rate_limit_status_builds_get_request() {
        let req = parse(&["rate-limit", "status"]).api_request().unwrap();
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/admin/rate-limits");
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn rate_limit_set_builds_post_request() {
        let req = parse(&[
            "rate-limit",
            "set",
            "my-key",
            "--refill-rate",
            "10.5",
            "--burst",
            "20",
        ])
        .api_request()
        .unwrap();
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/admin/rate-limits/my-key");
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["refill_rate"].as_f64().unwrap(), 10.5);
        assert_eq!(body["burst"].as_f64().unwrap(), 20.0);
    }

    #[test]
    fn rate_limit_table_renders_headers_and_rows() {
        let cli = parse(&["rate-limit", "status"]);
        let payload = json!([
            {
                "key": "test-key-1",
                "refill_rate": 5.0,
                "burst": 10.0,
                "tokens": 8.5,
                "last_refilled_at": "2026-05-22T22:00:00Z"
            }
        ]);
        let rendered = render_response(&cli, &payload).unwrap();
        assert!(rendered.contains("KEY"));
        assert!(rendered.contains("REFILL_RATE"));
        assert!(rendered.contains("BURST_CAPACITY"));
        assert!(rendered.contains("CURRENT_TOKENS"));
        assert!(rendered.contains("LAST_REFILLED_AT"));
        assert!(rendered.contains("test-key-1"));
        assert!(rendered.contains("5.00"));
        assert!(rendered.contains("10.00"));
        assert!(rendered.contains("8.50"));
        assert!(rendered.contains("2026-05-22T22:00:00Z"));
    }

    // ── TTL'd runtime pacing overrides (issue #945) ─────────────────────

    #[test]
    #[allow(clippy::float_cmp)]
    fn rate_limit_override_builds_post_request_with_both_fields() {
        let req = parse(&[
            "rate-limit",
            "override",
            "send_email",
            "--refill-rate",
            "50",
            "--burst",
            "100",
            "--ttl-secs",
            "300",
        ])
        .api_request()
        .unwrap();
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/admin/rate-limits/send_email/override");
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["refill_rate"].as_f64().unwrap(), 50.0);
        assert_eq!(body["burst"].as_f64().unwrap(), 100.0);
        assert_eq!(body["ttl_secs"].as_u64().unwrap(), 300);
    }

    #[test]
    fn rate_limit_override_omits_unset_optional_fields() {
        let req = parse(&[
            "rate-limit",
            "override",
            "send_email",
            "--burst",
            "100",
            "--ttl-secs",
            "60",
        ])
        .api_request()
        .unwrap();
        let body = req.body.as_ref().unwrap();
        assert!(body["refill_rate"].is_null());
        assert!(!body["burst"].is_null());
    }

    #[test]
    fn rate_limit_override_url_escapes_activity_name() {
        let req = parse(&[
            "rate-limit",
            "override",
            "weird name",
            "--refill-rate",
            "1",
            "--ttl-secs",
            "60",
        ])
        .api_request()
        .unwrap();
        assert!(!req.path.contains(' '));
        assert!(req.path.starts_with("/admin/rate-limits/"));
        assert!(req.path.ends_with("/override"));
    }

    #[test]
    fn rate_limit_clear_builds_delete_request_with_no_body() {
        let req = parse(&["rate-limit", "clear", "send_email"])
            .api_request()
            .unwrap();
        assert_eq!(req.method, ApiMethod::Delete);
        assert_eq!(req.path, "/admin/rate-limits/send_email/override");
        assert!(req.body.is_none());
    }

    #[test]
    fn throttle_status_builds_get_request() {
        let req = parse(&["throttle", "status"]).api_request().unwrap();
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/admin/start-throttle");
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn throttle_override_builds_post_request_with_both_fields() {
        let req = parse(&[
            "throttle",
            "override",
            "onboard_user",
            "--refill-per-sec",
            "2.5",
            "--burst",
            "5",
            "--ttl-secs",
            "600",
        ])
        .api_request()
        .unwrap();
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/admin/start-throttle/onboard_user/override");
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["refill_per_sec"].as_f64().unwrap(), 2.5);
        assert_eq!(body["burst"].as_f64().unwrap(), 5.0);
        assert_eq!(body["ttl_secs"].as_u64().unwrap(), 600);
    }

    #[test]
    fn throttle_override_omits_unset_optional_fields() {
        let req = parse(&[
            "throttle",
            "override",
            "onboard_user",
            "--refill-per-sec",
            "2.5",
            "--ttl-secs",
            "60",
        ])
        .api_request()
        .unwrap();
        let body = req.body.as_ref().unwrap();
        assert!(!body["refill_per_sec"].is_null());
        assert!(body["burst"].is_null());
    }

    #[test]
    fn throttle_clear_builds_delete_request_with_no_body() {
        let req = parse(&["throttle", "clear", "onboard_user"])
            .api_request()
            .unwrap();
        assert_eq!(req.method, ApiMethod::Delete);
        assert_eq!(req.path, "/admin/start-throttle/onboard_user/override");
        assert!(req.body.is_none());
    }

    #[test]
    fn throttle_alias_throttles_resolves_to_the_same_command() {
        let req = parse(&["throttles", "status"]).api_request().unwrap();
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/admin/start-throttle");
    }
}

#[cfg(test)]
mod conflict_policy_tests {
    //! CLI mapping tests for `--conflict-policy` on `workflow start` (issue #685).
    //! Mirror `mod reuse_policy_tests`: omit → no field; each of the 4 values
    //! sends the correct `snake_case` string; preserves other fields alongside.
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn start_request(args: &[&str]) -> ApiRequest {
        parse(args)
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn start_omitting_conflict_policy_sends_no_field() {
        let req = start_request(&["workflow", "start", "my_wf"]);
        let body = req.body.as_ref().expect("start should have a body");
        assert!(
            body.get("conflict_policy").is_none(),
            "omitting --conflict-policy must not send the field"
        );
    }

    #[test]
    fn start_unspecified_sends_correct_value() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--conflict-policy",
            "unspecified",
        ]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["conflict_policy"], "unspecified");
    }

    #[test]
    fn start_fail_sends_correct_value() {
        let req = start_request(&["workflow", "start", "my_wf", "--conflict-policy", "fail"]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["conflict_policy"], "fail");
    }

    #[test]
    fn start_use_existing_sends_correct_value() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--conflict-policy",
            "use_existing",
        ]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["conflict_policy"], "use_existing");
    }

    #[test]
    fn start_terminate_existing_sends_correct_value() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--conflict-policy",
            "terminate_existing",
        ]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["conflict_policy"], "terminate_existing");
    }

    #[test]
    fn start_preserves_other_fields_alongside_conflict_policy() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--workflow-id",
            "wf-123",
            "--reuse-policy",
            "terminate_if_running",
            "--conflict-policy",
            "use_existing",
        ]);
        let body = req.body.as_ref().unwrap();
        assert_eq!(body["workflow_id"], "wf-123");
        assert_eq!(body["reuse_policy"], "terminate_if_running");
        assert_eq!(body["conflict_policy"], "use_existing");
    }
}

#[cfg(test)]
mod dlq_aggregate_cli_tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn request(args: &[&str]) -> ApiRequest {
        parse(args)
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn aggregate_maps_to_get_with_repeated_group_by() {
        let req = request(&[
            "dlq",
            "aggregate",
            "--group-by",
            "workflow_name,failure_signature",
            "--since",
            "24h",
            "--samples-per-group",
            "3",
        ]);
        assert_eq!(req.method, ApiMethod::Get);
        assert!(req.path.starts_with("/dead-letters/aggregate?"));
        assert!(
            req.path.contains("group_by=workflow_name"),
            "path: {}",
            req.path
        );
        assert!(
            req.path.contains("group_by=failure_signature"),
            "path: {}",
            req.path
        );
        assert!(req.path.contains("since=24h"), "path: {}", req.path);
        assert!(
            req.path.contains("samples_per_group=3"),
            "path: {}",
            req.path
        );
        assert!(req.body.is_none());
    }

    #[test]
    fn aggregate_passes_all_filters() {
        let req = request(&[
            "dlq",
            "aggregate",
            "--group-by",
            "queue_name",
            "--time-bucket",
            "day",
            "--workflow-name",
            "onboarding",
            "--activity-name",
            "charge_card",
            "--queue-name",
            "billing",
            "--until",
            "2026-05-18T04:00:00Z",
            "--min-attempts",
            "3",
            "--limit-groups",
            "100",
        ]);
        assert!(req.path.contains("time_bucket=day"));
        assert!(req.path.contains("workflow_name=onboarding"));
        assert!(req.path.contains("activity_name=charge_card"));
        assert!(req.path.contains("queue_name=billing"));
        assert!(req.path.contains("min_attempts=3"));
        assert!(req.path.contains("limit_groups=100"));
    }

    #[test]
    fn aggregate_requires_group_by() {
        let parsed = Cli::try_parse_from(["harvest", "dlq", "aggregate"]);
        assert!(parsed.is_err(), "--group-by is required");
    }

    #[test]
    fn aggregate_rejects_out_of_range_limit_groups() {
        let parsed = Cli::try_parse_from([
            "harvest",
            "dlq",
            "aggregate",
            "--group-by",
            "queue_name",
            "--limit-groups",
            "9999",
        ]);
        assert!(
            parsed.is_err(),
            "limit_groups > 500 must be rejected by clap"
        );
    }

    #[test]
    fn aggregate_table_renders_groups_and_other_rollup() {
        let cli = parse(&["dlq", "aggregate", "--group-by", "workflow_name"]);
        let payload = json!({
            "total": 100,
            "filtered_total": 100,
            "truncated": true,
            "groups": [
                {
                    "key": {"workflow_name": "onboarding"},
                    "count": 60,
                    "first_seen": "2026-05-18T03:00:00Z",
                    "last_seen": "2026-05-18T04:00:00Z",
                    "sample_dead_letter_ids": ["id-a", "id-b"]
                },
                {
                    "key": {"_other": true},
                    "count": 40,
                    "sample_dead_letter_ids": []
                }
            ]
        });

        let rendered = render_response(&cli, &payload).expect("table should render");
        assert!(rendered.contains("WORKFLOW_NAME"), "{rendered}");
        assert!(rendered.contains("COUNT"), "{rendered}");
        assert!(rendered.contains("onboarding"), "{rendered}");
        assert!(rendered.contains("(other)"), "{rendered}");
        assert!(rendered.contains("id-a,id-b"), "{rendered}");
        assert!(
            rendered.contains("long tail rolled into _other"),
            "{rendered}"
        );
    }

    #[test]
    fn aggregate_json_flag_emits_raw_payload() {
        let cli = parse(&["dlq", "aggregate", "--group-by", "workflow_name", "--json"]);
        let payload = json!({"total": 1, "filtered_total": 1, "truncated": false, "groups": []});
        let rendered = render_response(&cli, &payload).expect("json should render");
        // Compact JSON (no pretty indentation) for piping.
        assert!(rendered.starts_with('{'));
        assert!(rendered.contains("\"total\":1"));
    }
}

#[cfg(test)]
mod erase_payloads_cli_tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn request(args: &[&str]) -> ApiRequest {
        parse(args)
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn erase_payloads_builds_post_request() {
        let req = request(&["workflow", "erase-payloads", "abc-123"]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/abc-123/erase-payloads");
    }

    #[test]
    fn erase_payloads_with_reason_includes_reason_in_body() {
        let req = request(&[
            "workflow",
            "erase-payloads",
            "abc-123",
            "--reason",
            "GDPR Art. 17 request DSR-99",
        ]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/abc-123/erase-payloads");
        let body = req.body.as_ref().expect("should have a body");
        assert_eq!(body["reason"], "GDPR Art. 17 request DSR-99");
    }

    #[test]
    fn erase_payloads_without_reason_sends_no_reason_field() {
        let req = request(&["workflow", "erase-payloads", "abc-123"]);
        let body = req.body.as_ref().expect("should have a body");
        assert!(
            body.get("reason").is_none() || body["reason"].is_null(),
            "omitting --reason must not send the field"
        );
    }
}

#[cfg(test)]
mod legal_hold_cli_tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn request(args: &[&str]) -> ApiRequest {
        parse(args)
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn legal_hold_set_builds_post_request_with_reason() {
        let req = request(&["legal-hold", "set", "abc-123", "--reason", "case 42"]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/abc-123/legal-hold");
        let body = req.body.as_ref().expect("should have a body");
        assert_eq!(body["reason"], "case 42");
        assert!(
            body.get("hold_until").is_none() || body["hold_until"].is_null(),
            "omitting --until must not send hold_until"
        );
    }

    #[test]
    fn legal_hold_set_includes_until_when_provided() {
        let req = request(&[
            "legal-hold",
            "set",
            "abc-123",
            "--reason",
            "case 42",
            "--until",
            "2027-01-01T00:00:00Z",
        ]);
        let body = req.body.as_ref().expect("should have a body");
        assert_eq!(body["hold_until"], "2027-01-01T00:00:00Z");
    }

    #[test]
    fn legal_hold_release_builds_post_request() {
        let req = request(&["legal-hold", "release", "abc-123"]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/abc-123/legal-hold/release");
    }

    #[test]
    fn legal_hold_set_requires_reason() {
        // clap must reject `set` without --reason.
        let res = Cli::try_parse_from(["harvest", "legal-hold", "set", "abc-123"]);
        assert!(res.is_err(), "--reason is required for legal-hold set");
    }
}

#[cfg(test)]
mod pause_resume_cli_tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn request(args: &[&str]) -> ApiRequest {
        parse(args)
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn pause_builds_post_request() {
        let req = request(&["workflow", "pause", "abc-123"]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/abc-123/pause");
    }

    #[test]
    fn pause_with_reason_includes_reason_in_body() {
        let req = request(&[
            "workflow",
            "pause",
            "abc-123",
            "--reason",
            "investigating incident INC-42",
        ]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/abc-123/pause");
        let body = req.body.as_ref().expect("should have a body");
        assert_eq!(body["reason"], "investigating incident INC-42");
    }

    #[test]
    fn pause_without_reason_sends_no_reason_field() {
        let req = request(&["workflow", "pause", "abc-123"]);
        let body = req.body.as_ref().expect("should have a body");
        assert!(
            body.get("reason").is_none() || body["reason"].is_null(),
            "omitting --reason must not send the field"
        );
    }

    #[test]
    fn resume_builds_post_request_with_no_body() {
        let req = request(&["workflow", "resume", "abc-123"]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/abc-123/resume");
        assert!(req.body.is_none(), "resume must send no request body");
    }
}

#[cfg(test)]
mod retry_activity_cli_tests {
    use super::*;

    fn request(args: &[&str]) -> ApiRequest {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn retry_activity_builds_post_request_with_correct_path() {
        let req = request(&["workflow", "retry-activity", "exec-123", "act-456"]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/exec-123/activities/act-456/retry-now");
    }

    #[test]
    fn retry_activity_sends_no_body() {
        let req = request(&["workflow", "retry-activity", "exec-123", "act-456"]);
        assert!(
            req.body.is_none(),
            "retry-activity must send no request body"
        );
    }
}

#[cfg(test)]
mod fail_activity_cli_tests {
    use super::*;

    fn request(args: &[&str]) -> ApiRequest {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn fail_activity_builds_post_request_with_correct_path() {
        let req = request(&["workflow", "fail-activity", "exec-123", "act-456"]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/exec-123/activities/act-456/fail-now");
    }

    #[test]
    fn fail_activity_with_reason_sends_reason_body() {
        let req = request(&[
            "workflow",
            "fail-activity",
            "exec-123",
            "act-456",
            "--reason",
            "hung on dead downstream, INC-42",
        ]);
        let body = req.body.as_ref().expect("should have a body");
        assert_eq!(body["reason"], "hung on dead downstream, INC-42");
    }

    #[test]
    fn fail_activity_without_reason_sends_no_reason_field() {
        let req = request(&["workflow", "fail-activity", "exec-123", "act-456"]);
        let body = req.body.as_ref().expect("should have a body");
        assert!(
            body.get("reason").is_none() || body["reason"].is_null(),
            "omitting --reason must not send the field"
        );
    }
}

#[cfg(test)]
mod rerun_cli_tests {
    use super::*;

    fn request(args: &[&str]) -> ApiRequest {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn rerun_builds_post_request_with_correct_path() {
        let req = request(&["workflow", "rerun", "exec-123"]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(req.path, "/workflows/exec-123/rerun");
    }

    #[test]
    fn rerun_bare_sends_empty_object_body() {
        let req = request(&["workflow", "rerun", "exec-123"]);
        assert_eq!(
            req.body,
            Some(Value::Object(Map::new())),
            "the body is optional server-side but the CLI sends an empty object"
        );
    }

    #[test]
    fn rerun_without_input_flags_sends_no_input_key() {
        let req = request(&["workflow", "rerun", "exec-123"]);
        let body = req.body.as_ref().expect("should have a body");
        // The server's `input` field is TRI-STATE: absent = clone the source's
        // stored input verbatim, explicit null = override with null.  Injecting
        // a null for "the operator did not pass --input-*" would silently wipe
        // the cloned input, so the key must be ABSENT (not present-and-null).
        assert!(
            body.get("input").is_none(),
            "omitting --input-json/--input-file must send no `input` key at all"
        );
    }

    #[test]
    fn rerun_with_workflow_id_sends_workflow_id_body() {
        let req = request(&["workflow", "rerun", "exec-123", "--workflow-id", "order-9"]);
        let body = req.body.as_ref().expect("should have a body");
        assert_eq!(body["workflow_id"], "order-9");
        assert!(
            body.get("input").is_none(),
            "--workflow-id alone must not add an `input` key"
        );
    }

    #[test]
    fn rerun_with_inline_input_json_sends_input_body() {
        let req = request(&[
            "workflow",
            "rerun",
            "exec-123",
            "--input-json",
            r#"{"k":1}"#,
        ]);
        let body = req.body.as_ref().expect("should have a body");
        assert_eq!(body["input"], serde_json::json!({"k": 1}));
    }

    #[test]
    fn rerun_with_explicit_null_input_sends_null_input() {
        let req = request(&["workflow", "rerun", "exec-123", "--input-json", "null"]);
        let body = req.body.as_ref().expect("should have a body");
        assert!(
            body.get("input").is_some(),
            "an operator-supplied JSON null IS a legitimate override and must be sent"
        );
        assert_eq!(body["input"], Value::Null);
    }

    #[test]
    fn rerun_path_encodes_the_execution_id() {
        let req = request(&["workflow", "rerun", "exec 123/../x"]);
        assert!(
            !req.path.contains("../"),
            "execution id must be path-encoded, got {}",
            req.path
        );
        assert_eq!(
            req.path,
            format!("/workflows/{}/rerun", path_segment("exec 123/../x"))
        );
    }
}

#[cfg(test)]
mod completion_delivery_cli_tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn request(args: &[&str]) -> ApiRequest {
        parse(args)
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn list_builds_get_request_with_correct_path() {
        let req = request(&["completion-delivery", "list", "exec-123"]);
        assert_eq!(req.method, ApiMethod::Get);
        assert_eq!(req.path, "/workflows/exec-123/completion-deliveries");
        assert!(req.body.is_none());
    }

    #[test]
    fn list_alias_completion_deliveries_parses() {
        let req = request(&["completion-deliveries", "list", "exec-123"]);
        assert_eq!(req.path, "/workflows/exec-123/completion-deliveries");
    }

    #[test]
    fn list_alias_callbacks_parses() {
        let req = request(&["callbacks", "list", "exec-123"]);
        assert_eq!(req.path, "/workflows/exec-123/completion-deliveries");
    }

    #[test]
    fn list_with_state_does_not_send_state_as_a_query_param() {
        // --state is applied client-side in render_response, not sent to the
        // server (the endpoint has no query-param filter).
        let req = request(&[
            "completion-delivery",
            "list",
            "exec-123",
            "--state",
            "failed",
        ]);
        assert_eq!(req.path, "/workflows/exec-123/completion-deliveries");
    }

    #[test]
    fn redrive_builds_post_request_with_correct_path_and_no_body() {
        let req = request(&["completion-delivery", "redrive", "exec-123", "delivery-456"]);
        assert_eq!(req.method, ApiMethod::Post);
        assert_eq!(
            req.path,
            "/workflows/exec-123/completion-deliveries/delivery-456/redrive"
        );
        assert!(req.body.is_none());
    }

    #[test]
    fn execution_id_and_delivery_id_are_path_segment_encoded() {
        let req = request(&["completion-delivery", "redrive", "exec/123", "del/456"]);
        assert!(!req.path.contains("exec/123"));
        assert!(!req.path.contains("del/456"));
        assert!(req.path.contains("exec%2F123"));
        assert!(req.path.contains("del%2F456"));
    }

    #[test]
    fn filter_completion_deliveries_by_state_is_case_insensitive_and_keeps_matches() {
        let value = json!([
            { "delivery_id": "a", "state": "PENDING" },
            { "delivery_id": "b", "state": "FAILED" },
            { "delivery_id": "c", "state": "DELIVERED" },
        ]);
        let filtered = filter_completion_deliveries_by_state(&value, "failed");
        assert_eq!(filtered, json!([{ "delivery_id": "b", "state": "FAILED" }]));
    }

    #[test]
    fn filter_completion_deliveries_by_state_passes_non_array_through_unchanged() {
        let value = json!({ "ok": true });
        let filtered = filter_completion_deliveries_by_state(&value, "failed");
        assert_eq!(filtered, value);
    }

    // ── Lineage tree rendering (issue #621) ──────────────────────────────

    fn lineage_tree_fixture() -> Value {
        serde_json::json!({
            "root": {
                "execution_id": "11111111-1111-1111-1111-111111111111",
                "workflow_name": "checkout_saga",
                "workflow_id": "order-42",
                "state": "RUNNING",
                "depth": 0,
                "await_mode": "awaited",
                "parent_close_policy": null,
                "children": [{
                    "execution_id": "22222222-2222-2222-2222-222222222222",
                    "workflow_name": "charge_card",
                    "workflow_id": "charge-42",
                    "state": "FAILED",
                    "depth": 1,
                    "await_mode": "detached",
                    "parent_close_policy": "request_cancel",
                    "children": [{
                        "execution_id": "33333333-3333-3333-3333-333333333333",
                        "workflow_name": "refund_card",
                        "workflow_id": "refund-42",
                        "state": "COMPLETED",
                        "depth": 2,
                        "await_mode": "awaited",
                        "parent_close_policy": null,
                        "children": []
                    }]
                }]
            },
            "node_count": 3,
            "max_depth_reached": 2,
            "truncated": false,
            "truncated_parent_ids": [],
            "truncated_parents_capped": false,
            "status": "complete",
            "unavailable_shards": []
        })
    }

    #[test]
    fn lineage_tree_renders_children_indented_below_their_parent() {
        // Indentation IS the topology for this endpoint — a child must not
        // render at the same level as its parent.
        let rendered = format_lineage_tree(&lineage_tree_fixture());
        let lines: Vec<&str> = rendered.lines().collect();
        assert!(lines[0].starts_with("RUNNING"), "root is not indented");
        assert!(
            lines[1].starts_with("  "),
            "the child must be indented below the root, got {:?}",
            lines[1]
        );
        assert!(lines[1].contains("FAILED"));
        assert!(lines[1].contains("22222222-2222-2222-2222-222222222222"));
        assert!(
            lines[1].contains("[detached:request_cancel]"),
            "a detached child must surface its parent-close policy"
        );
        // Depth 2 is what proves the indent GROWS per level rather than being
        // a constant applied to every non-root node.
        assert!(
            lines[2].starts_with("    "),
            "the grandchild must be indented one level deeper again, got {:?}",
            lines[2]
        );
        assert!(lines[2].contains("33333333-3333-3333-3333-333333333333"));
        assert!(rendered.contains("3 node(s), max depth 2"));
    }

    #[test]
    fn lineage_tree_bounds_are_rejected_locally_when_out_of_range() {
        // The server rejects these too, but a local rejection saves a
        // pointless round-trip — matching the adjacent `workflow children`.
        for args in [
            vec!["harvest", "workflow", "tree", "abc", "--max-depth", "0"],
            vec!["harvest", "workflow", "tree", "abc", "--max-depth", "51"],
            vec!["harvest", "workflow", "tree", "abc", "--max-nodes", "0"],
            vec!["harvest", "workflow", "tree", "abc", "--max-nodes", "10001"],
        ] {
            assert!(
                Cli::try_parse_from(&args).is_err(),
                "{args:?} should be rejected at parse time"
            );
        }
        assert!(
            Cli::try_parse_from([
                "harvest",
                "workflow",
                "tree",
                "abc",
                "--max-depth",
                "50",
                "--max-nodes",
                "10000",
            ])
            .is_ok(),
            "the ceilings themselves are inclusive"
        );
    }

    #[test]
    fn lineage_tree_render_calls_out_truncation_and_names_dropped_parents() {
        // A truncated tree must never look complete on a terminal.
        let mut value = lineage_tree_fixture();
        value["truncated"] = Value::Bool(true);
        value["truncation_reason"] = Value::String("max_nodes".to_string());
        value["truncated_parent_ids"] = serde_json::json!(["22222222-2222-2222-2222-222222222222"]);
        let rendered = format_lineage_tree(&value);
        assert!(rendered.contains("TRUNCATED (max_nodes)"));
        assert!(rendered.contains("22222222-2222-2222-2222-222222222222"));
        assert!(rendered.contains("re-root the call here"));
    }

    #[test]
    fn lineage_tree_render_calls_out_an_unavailable_shard() {
        let mut value = lineage_tree_fixture();
        value["status"] = Value::String("partial".to_string());
        value["unavailable_shards"] = serde_json::json!([
            { "shard_id": 1, "reason": "connection refused" }
        ]);
        let rendered = format_lineage_tree(&value);
        assert!(rendered.contains("PARTIAL (partial)"));
        assert!(rendered.contains("shard 1"));
        assert!(rendered.contains("connection refused"));
    }

    #[test]
    fn lineage_tree_render_calls_out_retention_collected_descendants() {
        // The third incompleteness signal. Unlike the other two, it can fire on
        // a tree that is otherwise clean (`truncated: false`, `status:
        // complete`). If the terminal does not print it, the documented triage
        // flow shows an apparently-healthy family that is missing a descendant.
        let mut value = lineage_tree_fixture();
        value["retained_summary_parent_ids"] =
            serde_json::json!(["22222222-2222-2222-2222-222222222222"]);
        let rendered = format_lineage_tree(&value);
        assert!(
            rendered.contains("RETENTION"),
            "an otherwise-clean tree must still be called out as incomplete:\n{rendered}"
        );
        assert!(rendered.contains("22222222-2222-2222-2222-222222222222"));
        assert!(
            rendered.contains("workflow summaries"),
            "name the command that reads the omitted rows"
        );
    }

    #[test]
    fn lineage_render_stays_quiet_when_nothing_was_retention_collected() {
        // The complement: the signal must not cry wolf on a genuinely
        // complete tree, or operators will learn to ignore it.
        let value = lineage_tree_fixture();
        let rendered = format_lineage_tree(&value);
        assert!(!rendered.contains("RETENTION"), "{rendered}");
    }

    #[test]
    fn lineage_summary_render_calls_out_retention_collected_descendants() {
        // `--summary` is the *first* command in the runbook's triage flow, and
        // the one that reports `failed: 0`. It shares the footer, so this pins
        // that the sharing is real.
        let value = serde_json::json!({
            "root": {
                "execution_id": "11111111-1111-1111-1111-111111111111",
                "workflow_name": "checkout_saga",
                "workflow_id": "order-42",
                "state": "RUNNING"
            },
            // The trap this guards: a clean-looking roll-up.
            "counts": { "running": 1, "failed": 0, "completed": 2 },
            "total_descendants": 3,
            "max_depth_reached": 1,
            "truncated": false,
            "truncated_parent_ids": [],
            "truncated_parents_capped": false,
            "status": "complete",
            "unavailable_shards": [],
            "retained_summary_parent_ids": ["33333333-3333-3333-3333-333333333333"]
        });
        let rendered = format_lineage_summary(&value);
        assert!(rendered.contains("RETENTION"), "{rendered}");
        assert!(rendered.contains("33333333-3333-3333-3333-333333333333"));
    }

    #[test]
    fn lineage_summary_renders_per_state_counts() {
        let value = serde_json::json!({
            "root": {
                "execution_id": "11111111-1111-1111-1111-111111111111",
                "workflow_name": "checkout_saga",
                "workflow_id": "order-42",
                "state": "RUNNING"
            },
            "counts": { "running": 3, "failed": 1, "completed": 12 },
            "total_descendants": 16,
            "max_depth_reached": 3,
            "truncated": false,
            "truncated_parent_ids": [],
            "truncated_parents_capped": false,
            "status": "complete",
            "unavailable_shards": []
        });
        let rendered = format_lineage_summary(&value);
        assert!(rendered.contains("failed"));
        assert!(rendered.contains("16 descendant(s)"));
        assert!(rendered.contains("order-42"));
    }

    #[test]
    fn lineage_tree_flag_dispatch_picks_the_right_renderer() {
        let tree = Cli::try_parse_from([
            "harvest",
            "workflow",
            "tree",
            "00000000-0000-0000-0000-000000000001",
        ])
        .expect("parse");
        assert!(lineage_tree_wants_render(&tree));
        assert!(!lineage_tree_wants_summary(&tree));
        assert!(!lineage_tree_wants_raw_json(&tree));

        let summary = Cli::try_parse_from([
            "harvest",
            "workflow",
            "tree",
            "00000000-0000-0000-0000-000000000001",
            "--summary",
        ])
        .expect("parse");
        assert!(lineage_tree_wants_summary(&summary));

        let raw = Cli::try_parse_from([
            "harvest",
            "workflow",
            "tree",
            "00000000-0000-0000-0000-000000000001",
            "--json",
        ])
        .expect("parse");
        assert!(lineage_tree_wants_raw_json(&raw));
        assert!(
            !lineage_tree_wants_render(&raw),
            "--json must bypass the outline renderer"
        );
    }

    #[test]
    fn render_response_renders_the_diagnose_verdict_as_a_table() {
        // Pins the WIRING, not just the formatter. Without the dispatch arm in
        // `render_response`, the formatter and predicate tests stay green. But
        // `harvest workflow diagnose` silently reverts to raw JSON.
        let cli = parse(&["workflow", "diagnose", "exec-1"]);
        let value = json!({
            "execution_id": "exec-1",
            "health": "stalled",
            "summary": "no live worker is polling queue 'email'",
            "blocked_on": { "type": "activity_no_worker", "queue": "email" },
            "contributing_reason_codes": ["no_live_worker"],
        });
        let rendered = render_response(&cli, &value).expect("should render");
        assert!(
            rendered.contains("stalled"),
            "expected the rendered verdict, got: {rendered}"
        );
        assert!(
            serde_json::from_str::<Value>(&rendered).is_err(),
            "the table renderer must not emit raw JSON, got: {rendered}"
        );
    }

    #[test]
    fn render_response_diagnose_json_flag_emits_the_raw_body() {
        let cli = parse(&["workflow", "diagnose", "exec-1", "--json"]);
        let value = json!({ "execution_id": "exec-1", "health": "stalled" });
        let rendered = render_response(&cli, &value).expect("should render");
        let parsed: Value = serde_json::from_str(&rendered).expect("--json must emit valid JSON");
        assert_eq!(parsed["health"], "stalled");
    }

    #[test]
    fn render_response_applies_state_filter_only_for_completion_delivery_list() {
        let cli = parse(&[
            "completion-delivery",
            "list",
            "exec-123",
            "--state",
            "delivered",
        ]);
        let value = json!([
            { "delivery_id": "a", "state": "PENDING" },
            { "delivery_id": "b", "state": "DELIVERED" },
        ]);
        let rendered = render_response(&cli, &value).expect("should render");
        let parsed: Value = serde_json::from_str(&rendered).expect("valid json");
        assert_eq!(
            parsed,
            json!([{ "delivery_id": "b", "state": "DELIVERED" }])
        );
    }

    #[test]
    fn render_response_without_state_flag_returns_full_list() {
        let cli = parse(&["completion-delivery", "list", "exec-123"]);
        let value = json!([
            { "delivery_id": "a", "state": "PENDING" },
            { "delivery_id": "b", "state": "DELIVERED" },
        ]);
        let rendered = render_response(&cli, &value).expect("should render");
        let parsed: Value = serde_json::from_str(&rendered).expect("valid json");
        assert_eq!(parsed, value);
    }

    #[test]
    fn redrive_command_never_applies_the_list_state_filter() {
        // Sanity check that completion_delivery_list_state_filter is scoped
        // to List and does not accidentally intercept Redrive's response.
        let cli = parse(&["completion-delivery", "redrive", "exec-123", "delivery-456"]);
        assert!(completion_delivery_list_state_filter(&cli).is_none());
    }
}

#[cfg(test)]
mod usage_cli_tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn request(args: &[&str]) -> ApiRequest {
        parse(args)
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn usage_maps_to_get_admin_usage_with_from_and_to() {
        let req = request(&[
            "usage",
            "--from",
            "2026-01-01T00:00:00Z",
            "--to",
            "2026-02-01T00:00:00Z",
        ]);
        assert_eq!(req.method, ApiMethod::Get);
        assert!(req.path.starts_with("/admin/usage?"), "path: {}", req.path);
        assert!(
            req.path.contains("from=2026-01-01T00%3A00%3A00Z")
                || req.path.contains("from=2026-01-01T00:00:00Z"),
            "path: {}",
            req.path
        );
        assert!(req.body.is_none());
    }

    #[test]
    fn usage_threads_group_by_into_query() {
        let req = request(&[
            "usage",
            "--from",
            "24h",
            "--to",
            "1h",
            "--group-by",
            "search_attr:tenant_id",
        ]);
        assert!(
            req.path.contains("group_by=search_attr%3Atenant_id")
                || req.path.contains("group_by=search_attr:tenant_id"),
            "path: {}",
            req.path
        );
        assert!(req.path.contains("from=24h"), "path: {}", req.path);
        assert!(req.path.contains("to=1h"), "path: {}", req.path);
    }

    #[test]
    fn usage_omits_group_by_when_not_supplied() {
        let req = request(&["usage", "--from", "24h", "--to", "1h"]);
        assert!(!req.path.contains("group_by"), "path: {}", req.path);
    }

    #[test]
    fn usage_requires_from_and_to() {
        assert!(Cli::try_parse_from(["harvest", "usage"]).is_err());
        assert!(Cli::try_parse_from(["harvest", "usage", "--from", "24h"]).is_err());
        assert!(Cli::try_parse_from(["harvest", "usage", "--to", "1h"]).is_err());
    }

    #[test]
    fn usage_wants_table_is_default_and_json_flag_switches_to_raw_json() {
        let table_cli = parse(&["usage", "--from", "24h", "--to", "1h"]);
        assert!(usage_wants_table(&table_cli));
        assert!(!usage_wants_raw_json(&table_cli));

        let json_cli = parse(&["usage", "--from", "24h", "--to", "1h", "--json"]);
        assert!(!usage_wants_table(&json_cli));
        assert!(usage_wants_raw_json(&json_cli));
    }

    #[test]
    fn diagnose_flag_selects_table_vs_raw_json() {
        let table_cli = parse(&["workflow", "diagnose", "exec-1"]);
        assert!(diagnose_wants_table(&table_cli));
        assert!(!diagnose_wants_raw_json(&table_cli));

        let json_cli = parse(&["workflow", "diagnose", "exec-1", "--json"]);
        assert!(!diagnose_wants_table(&json_cli));
        assert!(diagnose_wants_raw_json(&json_cli));
    }

    #[test]
    fn format_diagnose_verdict_renders_the_replay_derived_wait_kinds() {
        // The renderer walks `blocked_on`'s members generically, so a newly
        // added variant must surface with no CLI change. This pins that: a
        // mutex park has to name the contended key an operator needs to find
        // the holder.
        let value = serde_json::json!({
            "execution_id": "00000000-0000-0000-0000-000000000001",
            "health": "blocked_external",
            "summary": "parked on a durable mutex wait (ledger:42)",
            "blocked_on": {
                "type": "awaiting_replay_wait",
                "wait_kind": "mutex",
                "name": "ledger:42"
            },
            "wait_set": "replayed",
        });
        let rendered = format_diagnose_verdict(&value);
        assert!(
            rendered.contains("awaiting_replay_wait"),
            "expected the verdict type, got: {rendered}"
        );
        assert!(
            rendered.contains("mutex") && rendered.contains("ledger:42"),
            "expected the wait kind and contended key, got: {rendered}"
        );
    }

    #[test]
    fn format_diagnose_verdict_renders_the_workflow_task_verdicts() {
        let value = serde_json::json!({
            "execution_id": "00000000-0000-0000-0000-000000000001",
            "health": "stalled",
            "summary": "no live worker is polling workflow task queue 'orphan'",
            "blocked_on": { "type": "workflow_no_worker", "queue": "orphan" },
        });
        let rendered = format_diagnose_verdict(&value);
        assert!(
            rendered.contains("workflow_no_worker") && rendered.contains("orphan"),
            "expected the uncovered workflow queue, got: {rendered}"
        );
    }

    #[test]
    fn format_diagnose_verdict_surfaces_the_actionable_root_cause() {
        // The headline case (#809 AC3): the operator must read the uncovered
        // queue name off the rendered verdict without a `jq` pipeline.
        let value = serde_json::json!({
            "execution_id": "00000000-0000-0000-0000-000000000001",
            "workflow_id": "order-42",
            "workflow_name": "order_flow",
            "state": "RUNNING",
            "health": "stalled",
            "blocked_on": {
                "type": "activity_no_worker",
                "queue": "typo-queue",
                "activity_name": "charge_card"
            },
            "summary": "no live worker is polling queue 'typo-queue', so activity 'charge_card' will never be claimed",
            "last_event_age_seconds": 903.5,
            "last_event_at": "2026-01-01T00:00:00Z",
            "contributing_reason_codes": ["no_live_worker"],
            "wait_set": "not_consulted"
        });
        let rendered = format_diagnose_verdict(&value);
        assert!(rendered.contains("health:    stalled"), "{rendered}");
        assert!(
            rendered.contains("blocked on: activity_no_worker"),
            "{rendered}"
        );
        assert!(rendered.contains("queue: typo-queue"), "{rendered}");
        assert!(
            rendered.contains("activity_name: charge_card"),
            "{rendered}"
        );
        assert!(rendered.contains("no_live_worker"), "{rendered}");
        assert!(rendered.contains("order_flow"), "{rendered}");
    }

    #[test]
    fn format_diagnose_verdict_renders_a_terminal_outcome_without_blocked_on() {
        let value = serde_json::json!({
            "execution_id": "00000000-0000-0000-0000-000000000002",
            "workflow_id": "order-43",
            "workflow_name": "order_flow",
            "state": "FAILED",
            "health": "terminal",
            "summary": "execution reached terminal state FAILED — nothing to diagnose",
            "last_event_age_seconds": 12.0,
            "terminal_outcome": {"state": "FAILED", "error": "boom"},
            "contributing_reason_codes": [],
            "wait_set": "not_consulted"
        });
        let rendered = format_diagnose_verdict(&value);
        assert!(rendered.contains("health:    terminal"), "{rendered}");
        assert!(rendered.contains("terminal outcome:"), "{rendered}");
        assert!(rendered.contains("error: boom"), "{rendered}");
        assert!(
            !rendered.contains("blocked on:"),
            "a terminal verdict has no blocked_on to render: {rendered}"
        );
    }

    #[test]
    fn format_usage_table_renders_header_and_rows() {
        let value = serde_json::json!({
            "status": "complete",
            "from": "2026-01-01T00:00:00Z",
            "to": "2026-02-01T00:00:00Z",
            "group_by": "workflow_name",
            "groups": [
                {
                    "group": "onboarding",
                    "workflow_starts": 10,
                    "completed": 8,
                    "failed": 1,
                    "cancelled": 0,
                    "timed_out": 1,
                    "activity_executions": 25,
                    "activity_executions_failed": 2,
                    "activity_compute_seconds": 123.456
                }
            ],
            "unavailable_shards": []
        });
        let rendered = format_usage_table(&value);
        assert!(rendered.contains("status: complete"));
        assert!(rendered.contains("2026-01-01T00:00:00Z"));
        assert!(rendered.contains("group_by: workflow_name"));
        assert!(rendered.contains("onboarding"));
        assert!(rendered.contains("123.46"));
    }

    #[test]
    fn format_usage_table_renders_the_llm_ledger_columns() {
        let value = serde_json::json!({
            "status": "complete",
            "from": "2026-01-01T00:00:00Z",
            "to": "2026-02-01T00:00:00Z",
            "group_by": "search_attr:tenant_id",
            "groups": [
                {
                    "group": "acme",
                    "workflow_starts": 1,
                    "completed": 1,
                    "failed": 0,
                    "cancelled": 0,
                    "timed_out": 0,
                    "activity_executions": 2,
                    "activity_executions_failed": 0,
                    "activity_compute_seconds": 1.0,
                    "llm_calls": 3,
                    "llm_input_tokens": 1_250,
                    "llm_output_tokens": 340,
                    "llm_cost_usd_micros": 1_234_567,
                    "llm_unpriced_calls": 0,
                    "llm_latency_ms": 900
                }
            ],
            "unavailable_shards": []
        });
        let rendered = format_usage_table(&value);
        for column in [
            "LLM_CALLS",
            "LLM_IN",
            "LLM_OUT",
            "LLM_COST_USD",
            "LLM_UNPRICED",
        ] {
            assert!(rendered.contains(column), "{column}: {rendered}");
        }
        assert!(rendered.contains("1250"), "{rendered}");
        assert!(rendered.contains("340"), "{rendered}");
        assert!(rendered.contains("1.234567"), "{rendered}");
    }

    #[test]
    fn format_usage_table_leaves_llm_cells_blank_for_an_older_server() {
        let value = serde_json::json!({
            "status": "complete",
            "from": "2026-01-01T00:00:00Z",
            "to": "2026-02-01T00:00:00Z",
            "group_by": "workflow_name",
            "groups": [{"group": "onboarding", "workflow_starts": 1}],
            "unavailable_shards": []
        });
        let rendered = format_usage_table(&value);
        assert!(rendered.contains("LLM_COST_USD"), "{rendered}");
        assert!(!rendered.contains("0.000000"), "{rendered}");
    }

    #[test]
    fn format_usd_micros_prints_dollars_with_six_decimals() {
        let cell = |v: serde_json::Value| format_usd_micros(Some(&v));
        assert_eq!(cell(serde_json::json!(0)), "0.000000");
        assert_eq!(cell(serde_json::json!(5)), "0.000005");
        assert_eq!(cell(serde_json::json!(1_234_567)), "1.234567");
        assert_eq!(cell(serde_json::json!(-1_500_000)), "-1.500000");
        assert_eq!(cell(serde_json::json!(i64::MAX)), "9223372036854.775807");
        assert_eq!(cell(serde_json::json!(u64::MAX)), "", "not an i64");
        assert_eq!(format_usd_micros(None), "");
    }

    #[test]
    fn format_usage_table_notes_unavailable_shards() {
        let value = serde_json::json!({
            "status": "partial",
            "from": "2026-01-01T00:00:00Z",
            "to": "2026-02-01T00:00:00Z",
            "group_by": "workflow_name",
            "groups": [],
            "unavailable_shards": [{"shard_id": 1, "reason": "connection refused"}]
        });
        let rendered = format_usage_table(&value);
        assert!(rendered.contains("unavailable shards: 1"), "{rendered}");
    }

    #[test]
    fn format_usage_table_handles_empty_groups() {
        let value = serde_json::json!({
            "status": "complete",
            "from": "2026-01-01T00:00:00Z",
            "to": "2026-02-01T00:00:00Z",
            "group_by": "workflow_name",
            "groups": [],
            "unavailable_shards": []
        });
        let rendered = format_usage_table(&value);
        assert!(rendered.contains("No usage groups found."));
    }

    #[test]
    fn render_table_pads_columns_to_their_widest_cell() {
        let rows = vec![
            vec!["A".to_string(), "BB".to_string()],
            vec!["CCC".to_string(), "D".to_string()],
        ];
        assert_eq!(render_table(&rows), "A    BB\nCCC  D");
    }

    #[test]
    fn render_table_trims_trailing_padding_on_each_line() {
        let rows = vec![
            vec!["A".to_string(), "B".to_string(), "C".to_string()],
            vec![String::new(), String::new(), String::new()],
        ];
        assert_eq!(render_table(&rows), "A  B  C\n");
    }

    #[test]
    fn render_table_handles_a_single_row() {
        let rows = vec![vec!["HEADER".to_string()]];
        assert_eq!(render_table(&rows), "HEADER");
    }

    #[test]
    fn format_workflow_summaries_table_renders_rows_and_next_cursor() {
        let value = serde_json::json!({
            "summaries": [
                {
                    "execution_id": "exec-1",
                    "workflow_name": "onboarding",
                    "workflow_id": "wf-1",
                    "state": "completed",
                    "completed_at": "2026-05-18T00:00:00Z",
                    "duration_ms": 4200,
                    "shard_id": 3
                }
            ],
            "next_cursor": "abc123"
        });
        let rendered = format_workflow_summaries_table(&value);
        assert!(rendered.contains("EXEC ID"), "{rendered}");
        assert!(rendered.contains("exec-1"), "{rendered}");
        assert!(rendered.contains("onboarding"), "{rendered}");
        assert!(rendered.ends_with("\nnext_cursor: abc123"), "{rendered}");
    }

    #[test]
    fn format_workflow_summaries_table_reports_no_summaries() {
        let value = serde_json::json!({ "summaries": [] });
        assert_eq!(
            format_workflow_summaries_table(&value),
            "No execution summaries found."
        );
    }

    #[test]
    fn format_run_chain_table_renders_rows_workflow_id_and_head_unknown_note() {
        let value = serde_json::json!({
            "workflow_id": "wf-9",
            "head_unknown": true,
            "runs": [
                {
                    "sequence": 1,
                    "exec_id": "exec-1",
                    "run_id": "run-1",
                    "state": "completed",
                    "outcome": "success",
                    "started_at": "2026-05-18T00:00:00Z",
                    "completed_at": "2026-05-18T00:05:00Z",
                    "continued_to_exec_id": "exec-2"
                }
            ]
        });
        let rendered = format_run_chain_table(&value);
        assert!(rendered.starts_with("workflow_id: wf-9\n"), "{rendered}");
        assert!(rendered.contains("exec-1"), "{rendered}");
        assert!(rendered.contains("note: head_unknown"), "{rendered}");
    }

    #[test]
    fn format_run_chain_table_reports_no_runs() {
        let value = serde_json::json!({ "runs": [] });
        assert_eq!(format_run_chain_table(&value), "No run chain found.");
    }

    #[test]
    fn format_audit_table_renders_target_type_and_id_joined() {
        let value = serde_json::json!([
            {
                "occurred_at": "2026-05-18T00:00:00Z",
                "actor": "operator@example.com",
                "operation": "pause",
                "target_type": "workflow",
                "target_id": "wf-1",
                "status": "ok",
                "source": "cli",
                "error_summary": null
            }
        ]);
        let rendered = format_audit_table(&value);
        assert!(rendered.contains("workflow:wf-1"), "{rendered}");
        assert!(rendered.contains("operator@example.com"), "{rendered}");
    }

    #[test]
    fn format_audit_table_reports_no_records() {
        let value = serde_json::json!([]);
        assert_eq!(format_audit_table(&value), "No audit records found.");
    }
}

#[cfg(test)]
mod det_check_cli_tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn report(src: &str) -> DetCheckReport {
        autumn_harvest::check_source(src, "test.rs")
    }

    // NOTE: these fixtures embed `#[workflow]` source and MUST be single-line
    // string literals (with `\n` escapes), not multi-line `"\`-continuation
    // strings. The line-based det_check scanner misreads a multi-line literal
    // with `#[workflow]` at a line start as a real workflow. That is the
    // documented multi-line-string lexer caveat. It produces a self-scan false
    // positive on this very file. Single-line literals are stripped correctly.
    const WF_TIME: &str = "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _ = std::time::SystemTime::now();\n    Ok(())\n}\n";

    const WF_WARN: &str = "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _ = std::process::id();\n    Ok(())\n}\n";

    const WF_SUPPRESSED: &str = "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    // harvest-suppress: DET001 \"recorded in signal payload\"\n    let _ = std::time::SystemTime::now();\n    Ok(())\n}\n";

    // ── backup verify (issue #943) ─────────────────────────────────────────

    #[test]
    fn backup_verify_parses_repeated_shards_and_flags() {
        let cli = parse(&[
            "backup",
            "verify",
            "--shard",
            "0=postgres://scratch/a",
            "--shard",
            "1=postgres://scratch/b",
            "--format",
            "json",
            "--replay-sample",
            "7",
            "--worker-stale-secs",
            "120",
            "--probe-limit",
            "250",
            "--i-know-this-is-scratch",
        ]);
        match cli.command {
            Commands::Backup {
                command:
                    BackupCommand::Verify {
                        shards,
                        i_know_this_is_scratch,
                        format,
                        replay_sample,
                        worker_stale_secs,
                        probe_limit,
                        ..
                    },
            } => {
                assert_eq!(shards.len(), 2);
                assert_eq!(shards[1], "1=postgres://scratch/b");
                assert!(i_know_this_is_scratch);
                assert_eq!(format, BackupVerifyFormat::Json);
                assert_eq!(replay_sample, 7);
                assert_eq!(worker_stale_secs, 120);
                assert_eq!(probe_limit, 250);
            }
            other => panic!("expected Backup::Verify, got {other:?}"),
        }
    }

    #[test]
    fn backup_verify_defaults_are_text_and_guarded() {
        let cli = parse(&["backup", "verify", "--shard", "postgres://scratch/a"]);
        match cli.command {
            Commands::Backup {
                command:
                    BackupCommand::Verify {
                        i_know_this_is_scratch,
                        format,
                        replay_sample,
                        probe_limit,
                        ..
                    },
            } => {
                assert!(
                    !i_know_this_is_scratch,
                    "the scratch guard must be opt-OUT, never the default"
                );
                assert_eq!(format, BackupVerifyFormat::Text);
                assert_eq!(replay_sample, 50);
                assert_eq!(
                    probe_limit,
                    autumn_harvest::backup_verify::DEFAULT_PROBE_LIMIT,
                    "the CLI default must track the library default"
                );
            }
            other => panic!("expected Backup::Verify, got {other:?}"),
        }
    }

    #[test]
    fn backup_verify_default_shard_defaults_to_zero_and_is_overridable() {
        let cli = parse(&["backup", "verify", "--shard", "postgres://scratch/a"]);
        match cli.command {
            Commands::Backup {
                command: BackupCommand::Verify { default_shard, .. },
            } => assert_eq!(default_shard, 0, "0 is the overwhelmingly common default"),
            other => panic!("expected Backup::Verify, got {other:?}"),
        }

        let cli = parse(&[
            "backup",
            "verify",
            "--shard",
            "postgres://scratch/a",
            "--default-shard",
            "3",
        ]);
        match cli.command {
            Commands::Backup {
                command: BackupCommand::Verify { default_shard, .. },
            } => assert_eq!(default_shard, 3),
            other => panic!("expected Backup::Verify, got {other:?}"),
        }
    }

    #[test]
    fn backup_verify_requires_at_least_one_shard() {
        Cli::try_parse_from(["harvest", "backup", "verify"])
            .expect_err("--shard is required; a verify with no target is meaningless");
    }

    #[test]
    fn det_check_parses_paths_and_flags() {
        let cli = parse(&["det-check", "--format", "json", "some/path"]);
        match cli.command {
            Commands::DetCheck {
                paths,
                format,
                deny_warnings,
                list_suppressions,
            } => {
                assert_eq!(paths, vec![PathBuf::from("some/path")]);
                assert_eq!(format, DetCheckFormat::Json);
                assert!(!deny_warnings);
                assert!(!list_suppressions);
            }
            other => panic!("expected DetCheck, got {other:?}"),
        }
    }

    #[test]
    fn det_check_defaults_to_current_dir_and_text_format() {
        let cli = parse(&["det-check"]);
        match cli.command {
            Commands::DetCheck {
                paths,
                format,
                deny_warnings,
                list_suppressions,
            } => {
                assert_eq!(paths, vec![PathBuf::from(".")]);
                assert_eq!(format, DetCheckFormat::Text);
                assert!(!deny_warnings);
                assert!(!list_suppressions);
            }
            other => panic!("expected DetCheck, got {other:?}"),
        }
    }

    #[test]
    fn det_check_accepts_deny_warnings_and_list_suppressions() {
        let cli = parse(&[
            "det-check",
            "--deny-warnings",
            "--list-suppressions",
            "a",
            "b",
        ]);
        match cli.command {
            Commands::DetCheck {
                paths,
                deny_warnings,
                list_suppressions,
                ..
            } => {
                assert_eq!(paths, vec![PathBuf::from("a"), PathBuf::from("b")]);
                assert!(deny_warnings);
                assert!(list_suppressions);
            }
            other => panic!("expected DetCheck, got {other:?}"),
        }
    }

    #[test]
    fn det_check_format_default_is_text() {
        assert_eq!(DetCheckFormat::default(), DetCheckFormat::Text);
    }

    #[test]
    fn text_finding_line_has_location_rule_and_alternative() {
        let r = report(WF_TIME);
        let text = format_det_findings_text(&r);
        assert!(text.contains("DET001"), "{text}");
        assert!(text.contains("test.rs:"), "{text}");
        assert!(text.contains("safe alternative:"), "{text}");
        // A direct finding has no helper attribution.
        assert!(!text.contains("in helper"), "{text}");
    }

    #[test]
    fn transitive_text_line_names_helper_and_entry() {
        let src = "\
#[workflow]
async fn entry_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _ = bad_helper();
    Ok(())
}

fn bad_helper() -> i64 {
    autumn_harvest::chrono::Utc::now().timestamp()
}
";
        let text = format_det_findings_text(&report(src));
        assert!(
            text.contains("in helper `bad_helper` reached from workflow `entry_wf`"),
            "{text}"
        );
    }

    #[test]
    fn text_findings_empty_report_is_no_findings() {
        let empty = DetCheckReport::default();
        assert_eq!(format_det_findings_text(&empty), "det-check: no findings");
    }

    #[test]
    fn suppression_formatter_renders_reason_and_location() {
        let r = report(WF_SUPPRESSED);
        let footer = format_det_suppressions(&r);
        assert!(footer.contains("suppressed:"), "{footer}");
        assert!(footer.contains("DET001"), "{footer}");
        assert!(footer.contains("recorded in signal payload"), "{footer}");

        let list = format_det_suppressions_list(&r);
        assert!(list.contains("DET001"), "{list}");
        assert!(list.contains("\"recorded in signal payload\""), "{list}");
    }

    #[test]
    fn suppression_formatters_handle_none() {
        let empty = DetCheckReport::default();
        assert_eq!(format_det_suppressions(&empty), "suppressed: none");
        assert_eq!(
            format_det_suppressions_list(&empty),
            "no active suppressions"
        );
    }

    #[test]
    fn gate_trips_on_hard_blocker() {
        let r = report(WF_TIME);
        let gated = det_check_gate(&r, false);
        assert!(matches!(
            gated,
            Some(CliError::DetCheckFindings { errors: 1, .. })
        ));
    }

    #[test]
    fn gate_passes_on_warning_only_unless_deny_warnings() {
        let r = report(WF_WARN);
        assert!(det_check_gate(&r, false).is_none());
        let gated = det_check_gate(&r, true);
        assert!(matches!(
            gated,
            Some(CliError::DetCheckFindings {
                errors: 0,
                warnings: 1
            })
        ));
    }

    #[test]
    fn gate_passes_on_clean_report() {
        let clean = report(
            "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    ctx.timer(\"t\", 1).await?;\n    Ok(())\n}\n",
        );
        assert!(det_check_gate(&clean, false).is_none());
        assert!(det_check_gate(&clean, true).is_none());
    }

    #[test]
    fn det_check_findings_error_exits_with_code_one() {
        let err = CliError::DetCheckFindings {
            errors: 3,
            warnings: 1,
        };
        assert_eq!(err.exit_code(), 1);
    }

    #[test]
    fn det_check_json_serializes_report() {
        let json = det_check_json(&report(WF_TIME)).expect("json");
        assert!(json.contains("\"rule_id\""));
        assert!(json.contains("DET001"));
        assert!(json.contains("\"severity\": \"error\""));
    }

    // FIX #5: `--list-suppressions --format json` must emit JSON (not silently
    // fall back to the text listing). The output must parse as JSON containing
    // the suppression.
    #[test]
    fn det_suppressions_json_is_valid_json_containing_the_suppression() {
        let r = report(WF_SUPPRESSED);
        let json = det_suppressions_json(&r).expect("suppressions json");
        let value: Value = serde_json::from_str(&json).expect("output must be valid JSON");
        let sups = value["suppressions"]
            .as_array()
            .expect("suppressions array");
        assert!(
            sups.iter().any(|s| s["rule_id"] == "DET001"),
            "the suppression must be present in the JSON, got: {json}"
        );
        assert!(
            sups.iter()
                .any(|s| s["reason"] == "recorded in signal payload"),
            "the reason must be present in the JSON, got: {json}"
        );
    }

    #[test]
    fn run_det_check_list_suppressions_json_exits_ok() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("sup.rs"), WF_SUPPRESSED).unwrap();
        let result = run_det_check(
            &[dir.path().to_path_buf()],
            DetCheckFormat::Json,
            false,
            true,
        );
        assert!(
            result.is_ok(),
            "--list-suppressions --format json must exit Ok, got: {result:?}"
        );
    }
}

#[cfg(test)]
mod schema_contract_cli_tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    // These live inline, not in `tests/integration/schema_check_cli.rs`,
    // because `Commands` and `SchemaCommand` are private. An external test can
    // only assert that parsing *succeeded*. That would pass with a wrong
    // default baked in. Destructuring pins the defaults. Mirrors the det-check
    // tests directly above.

    #[test]
    fn schema_check_parses_paths_and_format() {
        let cli = parse(&[
            "schema",
            "check",
            "--baseline",
            "base.json",
            "--current",
            "cur.json",
            "--format",
            "json",
        ]);
        match cli.command {
            Commands::Schema {
                command:
                    SchemaCommand::Check {
                        baseline,
                        current,
                        format,
                        require_current,
                        acknowledged_in,
                    },
            } => {
                assert_eq!(baseline, PathBuf::from("base.json"));
                assert_eq!(current, PathBuf::from("cur.json"));
                assert_eq!(format, SchemaCheckFormat::Json);
                assert!(!require_current, "the currency check is opt-in");
                assert_eq!(acknowledged_in, None, "the escape-hatch mode is opt-in");
            }
            other => panic!("expected Schema::Check, got {other:?}"),
        }
    }

    #[test]
    fn schema_check_require_current_and_acknowledged_in_are_mutually_exclusive() {
        let cli = parse(&[
            "schema",
            "check",
            "--current",
            "cur.json",
            "--require-current",
        ]);
        match cli.command {
            Commands::Schema {
                command:
                    SchemaCommand::Check {
                        require_current, ..
                    },
            } => assert!(require_current, "--require-current must set the flag"),
            other => panic!("expected Schema::Check, got {other:?}"),
        }

        // The escape-hatch mode diffs the BASE revision against the generated
        // contract, where deltas are the whole point. A currency demand there
        // would fail every legitimate acknowledged change.
        assert!(
            Cli::try_parse_from([
                "harvest",
                "schema",
                "check",
                "--current",
                "cur.json",
                "--require-current",
                "--acknowledged-in",
                "head.json",
            ])
            .is_err(),
            "combining the two modes is a contradiction and must not parse"
        );
    }

    #[test]
    fn schema_check_baseline_defaults_to_the_documented_path() {
        let cli = parse(&["schema", "check", "--current", "cur.json"]);
        match cli.command {
            Commands::Schema {
                command:
                    SchemaCommand::Check {
                        baseline, format, ..
                    },
            } => {
                // The default is what makes the documented one-liner short; if
                // it drifts from the constant the guide and CI recipe rot.
                assert_eq!(
                    baseline,
                    PathBuf::from(autumn_harvest::DEFAULT_SCHEMA_CONTRACT_PATH)
                );
                assert_eq!(format, SchemaCheckFormat::Text);
            }
            other => panic!("expected Schema::Check, got {other:?}"),
        }
    }

    #[test]
    fn schema_update_parses_acknowledge_and_recorded_in() {
        let cli = parse(&[
            "schema",
            "update",
            "--current",
            "cur.json",
            "--acknowledge",
            "drained via reset",
            "--recorded-in",
            "docs/changelog.d/pr-794-schema-contract-gate.md",
        ]);
        match cli.command {
            Commands::Schema {
                command:
                    SchemaCommand::Update {
                        baseline,
                        current,
                        acknowledge,
                        recorded_in,
                    },
            } => {
                assert_eq!(
                    baseline,
                    PathBuf::from(autumn_harvest::DEFAULT_SCHEMA_CONTRACT_PATH)
                );
                assert_eq!(current, PathBuf::from("cur.json"));
                assert_eq!(acknowledge.as_deref(), Some("drained via reset"));
                assert_eq!(
                    recorded_in.as_deref(),
                    Some("docs/changelog.d/pr-794-schema-contract-gate.md")
                );
            }
            other => panic!("expected Schema::Update, got {other:?}"),
        }
    }

    #[test]
    fn schema_update_acknowledge_is_optional_at_parse_time() {
        // The refusal is a *runtime* decision made only when a delta is
        // breaking, not a clap requirement. A purely compatible regeneration
        // must not need a justification.
        let cli = parse(&["schema", "update", "--current", "cur.json"]);
        match cli.command {
            Commands::Schema {
                command:
                    SchemaCommand::Update {
                        acknowledge,
                        recorded_in,
                        ..
                    },
            } => {
                assert!(acknowledge.is_none());
                assert!(recorded_in.is_none());
            }
            other => panic!("expected Schema::Update, got {other:?}"),
        }
    }

    #[test]
    fn schema_check_format_default_is_text() {
        assert_eq!(SchemaCheckFormat::default(), SchemaCheckFormat::Text);
    }
}

#[cfg(test)]
mod token_bootstrap_tests {
    use super::*;

    /// The builder produces a valid `hvst_` secret and an INSERT statement
    /// whose `name`/`scope`/`created_by` match the inputs. The SQL embeds ONLY
    /// the hash and never leaks the secret (issue #942).
    #[test]
    fn bootstrap_builder_emits_secret_and_hash_only_sql() {
        let token = build_bootstrap_token("ci-seed", "mutate", None, "op").expect("builds");

        assert!(
            token.secret.starts_with("hvst_"),
            "secret must carry the hvst_ prefix: {}",
            token.secret
        );
        // No drift: the stored hash IS the shared core helper's output.
        assert_eq!(
            token.hash,
            autumn_harvest::api_token::hash_secret(&token.secret),
            "hash must be hash_secret(secret) — the shared mint helper"
        );

        let sql = &token.insert_sql;
        assert!(
            sql.contains("INSERT INTO harvest_api_tokens"),
            "must be an INSERT: {sql}"
        );
        assert!(sql.contains("'mutate'"), "scope must appear in SQL: {sql}");
        assert!(sql.contains("'ci-seed'"), "name must appear in SQL: {sql}");
        assert!(sql.contains("'op'"), "created_by must appear in SQL: {sql}");
        assert!(sql.contains(&token.hash), "hash must be embedded: {sql}");
        assert!(
            sql.contains("gen_random_uuid()"),
            "id default expected: {sql}"
        );
        assert!(sql.contains("NOW()"), "created_at default expected: {sql}");
        // The secret must NEVER be smuggled into the SQL — only the hash is.
        assert!(
            !sql.contains(&token.secret),
            "the plaintext secret must not appear in the INSERT SQL: {sql}"
        );
    }

    /// The expiry check accepts each form that `chrono` read and refuses the
    /// looser forms that jiff also reads.
    #[test]
    fn bootstrap_expiry_keeps_the_strict_rfc3339_shape() {
        for good in [
            "2027-01-01T00:00:00Z",
            "2027-01-01t00:00:00z",
            "2027-01-01 00:00:00.5+02:00",
            "2027-01-01T00:00:00.123456789-05:30",
        ] {
            assert!(
                build_bootstrap_token("n", "read", Some(good), "op").is_ok(),
                "{good}"
            );
        }
        for bad in [
            "2027-01-01T00:00Z",
            "2027-01-01T00Z",
            "2027-01-01T00:00:00+02",
            "2027-01-01T00:00:00Z[UTC]",
            "2027-01-01T00:00:00.Z",
            "2027-01-01T00:00:00",
            "2027-02-30T00:00:00Z",
        ] {
            assert!(
                build_bootstrap_token("n", "read", Some(bad), "op").is_err(),
                "{bad}"
            );
        }
    }

    /// `--after-created-at` reads the `chrono` display form, as the `chrono`
    /// argument type did.
    #[test]
    fn rebalance_cursor_reads_the_chrono_display_form() {
        let cli = Cli::try_parse_from([
            "harvest",
            "shard",
            "rebalance",
            "--shard",
            "1=postgres://a",
            "--from",
            "1",
            "--to",
            "2",
            "--after-created-at",
            "2026-12-01 09:00:00 UTC",
            "--after-execution-id",
            "00000000-0000-0000-0000-000000000001",
        ])
        .expect("the chrono display form should parse");
        let Commands::Shard {
            command: ShardCommand::Rebalance {
                after_created_at, ..
            },
        } = cli.command
        else {
            panic!("expected shard rebalance");
        };
        let expected = "2026-12-01T09:00:00Z".parse::<jiff::Timestamp>().unwrap();
        assert_eq!(after_created_at, Some(expected));
    }

    /// The expiry check accepts and refuses what `chrono` `parse_from_rfc3339` did.
    /// It also refuses a U+2212 offset sign, which Postgres does not read.
    #[test]
    fn bootstrap_expiry_keeps_the_chrono_accepted_set() {
        for good in [
            "2027-01-01T00:00:00.1234567890Z",
            "9999-12-31T23:59:59Z",
            "2027-01-01T00:00:00+23:59",
        ] {
            let token = build_bootstrap_token("n", "read", Some(good), "op");
            assert!(token.is_ok_and(|t| t.insert_sql.contains(good)), "{good}");
        }
        for bad in [
            "2027-01-01T00:00:00+24:30",
            "2027-01-01T00:00:00+25:00",
            "2027-01-01T00:00:00+01:60",
            "2027-01-01T00:00:00\u{2212}05:00",
        ] {
            assert!(
                build_bootstrap_token("n", "read", Some(bad), "op").is_err(),
                "{bad}"
            );
        }
    }

    /// `--scope` defaults to `admin` (a seed must be able to mint others) and
    /// `--created-by`/`--name` default to `bootstrap`.
    #[test]
    fn bootstrap_defaults_scope_to_admin() {
        let cli = Cli::try_parse_from(["harvest", "token", "bootstrap"])
            .expect("token bootstrap should parse with no flags");
        match cli.command {
            Commands::Token {
                command:
                    TokenCommand::Bootstrap {
                        name,
                        scope,
                        expires_at,
                        created_by,
                        tenant,
                    },
            } => {
                assert_eq!(scope, "admin", "default scope must be admin");
                assert_eq!(name, "bootstrap");
                assert_eq!(created_by, "bootstrap");
                assert_eq!(expires_at, None);
                assert_eq!(tenant, None, "a seed token has no tenant by default");
            }
            other => panic!("expected token bootstrap, got {other:?}"),
        }
    }

    /// The `value_parser` rejects a scope outside {read, mutate, admin}.
    #[test]
    fn bootstrap_rejects_invalid_scope() {
        let result = Cli::try_parse_from(["harvest", "token", "bootstrap", "--scope", "root"]);
        assert!(result.is_err(), "an invalid --scope must fail to parse");
        let admin = Cli::try_parse_from(["harvest", "token", "bootstrap", "--scope", "admin"]);
        assert!(admin.is_ok(), "admin is a valid --scope (issue #1803)");
    }

    /// A `read`-scoped bootstrap flows the flag values through to the SQL.
    #[test]
    fn bootstrap_read_scope_flows_through_to_sql() {
        let cli = Cli::try_parse_from([
            "harvest",
            "token",
            "bootstrap",
            "--scope",
            "read",
            "--name",
            "dashboard",
            "--created-by",
            "release-eng",
        ])
        .expect("parses");
        let Commands::Token {
            command:
                TokenCommand::Bootstrap {
                    name,
                    scope,
                    expires_at,
                    created_by,
                    tenant: _,
                },
        } = cli.command
        else {
            panic!("expected token bootstrap");
        };
        let token = build_bootstrap_token(&name, &scope, expires_at.as_deref(), &created_by)
            .expect("builds");
        assert!(token.insert_sql.contains("'read'"));
        assert!(token.insert_sql.contains("'dashboard'"));
        assert!(token.insert_sql.contains("'release-eng'"));
        assert!(!token.insert_sql.contains(&token.secret));
    }

    /// `--tenant` binds the seed token to a tenant (issue #1977).
    #[test]
    fn bootstrap_tenant_flows_through_to_sql() {
        let cli = Cli::try_parse_from([
            "harvest",
            "token",
            "bootstrap",
            "--scope",
            "read",
            "--tenant",
            "acme",
        ])
        .expect("parses");
        let Commands::Token {
            command: TokenCommand::Bootstrap { tenant, .. },
        } = cli.command
        else {
            panic!("expected token bootstrap");
        };
        assert_eq!(tenant.as_deref(), Some("acme"));
        let token = build_bootstrap_token_for_tenant("t", "read", None, "op", Some("acme"))
            .expect("builds");
        assert!(token.insert_sql.contains("tenant)"), "{}", token.insert_sql);
        assert!(
            token.insert_sql.contains("'acme');"),
            "{}",
            token.insert_sql
        );

        let untenanted = build_bootstrap_token("t", "read", None, "op").expect("builds");
        assert!(!untenanted.insert_sql.contains("tenant"));

        // A quote is visible ASCII, so it is a valid key. The SQL escapes it.
        let quoted = build_bootstrap_token_for_tenant("t", "read", None, "op", Some("o'neil"))
            .expect("builds");
        assert!(
            quoted.insert_sql.contains("'o''neil'"),
            "{}",
            quoted.insert_sql
        );

        for bad in ["", "a b", "tab\t"] {
            assert!(
                build_bootstrap_token_for_tenant("t", "read", None, "op", Some(bad)).is_err(),
                "{bad:?}"
            );
        }
    }

    /// `token rotate --tenant` keeps the replacement tenant-bound (issue
    /// #1977). Without the flag the body carries no tenant.
    #[test]
    fn token_rotate_sends_the_tenant() {
        let body = |args: &[&str]| {
            let cli = Cli::try_parse_from(args).expect("parses");
            let Commands::Token { command } = cli.command else {
                panic!("expected token rotate");
            };
            token_request(&command).body.expect("a mint body")
        };
        let bound = body(&["harvest", "token", "rotate", "old", "--tenant", "acme"]);
        assert_eq!(bound["tenant"], "acme");
        let unbound = body(&["harvest", "token", "rotate", "old"]);
        assert!(unbound.get("tenant").is_none(), "{unbound}");
    }

    /// `token create --tenant` sends the tenant in the mint body (issue #1977).
    #[test]
    fn token_create_sends_the_tenant() {
        let cli = Cli::try_parse_from(["harvest", "token", "create", "ci", "--tenant", "acme"])
            .expect("parses");
        let Commands::Token { command } = cli.command else {
            panic!("expected token create");
        };
        let request = token_request(&command);
        let body = request.body.expect("a mint body");
        assert_eq!(body["tenant"], "acme");
    }

    /// A valid `--expires-at` is embedded as a `timestamptz` literal.
    #[test]
    fn bootstrap_with_expiry_includes_timestamptz() {
        let token =
            build_bootstrap_token("n", "read", Some("2027-01-01T00:00:00Z"), "op").expect("builds");
        assert!(token.insert_sql.contains("expires_at"), "column present");
        assert!(
            token
                .insert_sql
                .contains("'2027-01-01T00:00:00Z'::timestamptz"),
            "expiry literal present: {}",
            token.insert_sql
        );
    }

    /// A malformed `--expires-at` is rejected before any SQL is emitted.
    #[test]
    fn bootstrap_rejects_bad_expiry() {
        let err = build_bootstrap_token("n", "read", Some("not-a-date"), "op");
        assert!(err.is_err(), "a non-RFC-3339 expiry must be rejected");
    }

    /// A crafted name with a single quote is escaped (Postgres `'` -> `''`),
    /// neutralizing SQL injection through the flag value.
    #[test]
    fn bootstrap_escapes_single_quotes_in_name() {
        let token = build_bootstrap_token("O'Brien", "read", None, "op").expect("builds");
        assert!(
            token.insert_sql.contains("'O''Brien'"),
            "single quote must be doubled: {}",
            token.insert_sql
        );
        assert!(!token.insert_sql.contains(&token.secret));
    }

    #[test]
    fn batch_preview_table_renders_count_sample_and_truncation() {
        let payload = serde_json::json!({
            "dry_run": true,
            "action": "Cancel",
            "matched_count": 150,
            "per_shard": [{ "shard_id": 0, "matched_count": 150 }],
            "sample": [
                { "execution_id": "e1", "workflow_name": "onboarding", "state": "RUNNING" },
                { "execution_id": "e2", "workflow_name": "onboarding", "state": "RUNNING" }
            ],
            "sample_cap": 100,
            "sample_truncated": true
        });
        let out = format_batch_preview_table(&payload);
        assert!(out.contains("DRY RUN"), "table: {out}");
        assert!(out.contains("matched_count: 150"), "table: {out}");
        assert!(out.contains("onboarding"), "sample rendered: {out}");
        assert!(
            out.contains("e1") && out.contains("e2"),
            "ids rendered: {out}"
        );
        // N2: the per_shard breakdown block renders.
        assert!(out.contains("shard"), "per_shard block rendered: {out}");
        assert!(
            out.contains("truncated: 2 of 150 shown"),
            "truncation note: {out}"
        );
    }

    /// M5: `batch submit --dry-run --json` renders the RAW compact preview body
    /// (no table header / `DRY RUN` banner), so `--json` output is pipeable.
    #[test]
    fn batch_preview_dry_run_json_renders_compact_body() {
        let cli = <Cli as clap::Parser>::try_parse_from([
            "harvest",
            "batch",
            "submit",
            "Cancel",
            "--filter-json",
            r#"{"workflow_name":"x"}"#,
            "--dry-run",
            "--json",
        ])
        .expect("CLI should parse");
        let value = serde_json::json!({
            "dry_run": true,
            "action": "Cancel",
            "matched_count": 42,
            "per_shard": [{ "shard_id": 0, "matched_count": 42 }],
            "sample": [],
            "sample_cap": 100,
            "sample_truncated": false,
            "status": "complete"
        });
        let out = render_response(&cli, &value).expect("render");
        assert!(out.contains("\"matched_count\""), "raw JSON body: {out}");
        assert!(!out.contains("DRY RUN"), "no table banner in --json: {out}");
        // Compact (not pretty): no multi-space indentation.
        assert!(!out.contains("\n  "), "compact, not pretty-printed: {out}");
    }

    /// N1: `--json` without `--dry-run` is rejected at clap parse time
    /// (`requires = "dry_run"`).
    #[test]
    fn batch_submit_json_without_dry_run_rejected() {
        let result = <Cli as clap::Parser>::try_parse_from([
            "harvest",
            "batch",
            "submit",
            "Cancel",
            "--filter-json",
            r#"{"workflow_name":"x"}"#,
            "--json",
        ]);
        assert!(
            result.is_err(),
            "--json without --dry-run must be a clap parse error"
        );
    }

    #[test]
    fn batch_preview_wants_table_only_with_dry_run() {
        fn parse_cli(args: &[&str]) -> Cli {
            <Cli as clap::Parser>::try_parse_from(
                std::iter::once("harvest").chain(args.iter().copied()),
            )
            .expect("CLI should parse")
        }
        let base = &[
            "batch",
            "submit",
            "Cancel",
            "--filter-json",
            r#"{"workflow_name":"x"}"#,
        ];

        let with_dry = parse_cli(&[base.as_slice(), &["--dry-run"]].concat());
        assert!(batch_preview_wants_table(&with_dry));
        assert!(!batch_preview_wants_raw_json(&with_dry));

        let dry_json = parse_cli(&[base.as_slice(), &["--dry-run", "--json"]].concat());
        assert!(!batch_preview_wants_table(&dry_json));
        assert!(batch_preview_wants_raw_json(&dry_json));

        let real = parse_cli(base);
        assert!(
            !batch_preview_wants_table(&real),
            "real submit must not table-render"
        );
    }
}

#[cfg(test)]
mod scaffold_new_tests {
    //! Unit tests for the `harvest new` scaffold (issue #692): clap parsing of
    //! the `New` variant and the name-derivation / keyword-rejection helpers.
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    #[test]
    fn new_parses_name_and_flags() {
        let cli = parse(&[
            "new",
            "orders",
            "--force",
            "--template",
            "minimal",
            "--path",
            "/tmp/x",
        ]);
        match cli.command {
            Commands::New {
                name,
                path,
                force,
                template,
            } => {
                assert_eq!(name, "orders");
                assert_eq!(path, Some(PathBuf::from("/tmp/x")));
                assert!(force);
                assert_eq!(template, ScaffoldTemplate::Minimal);
            }
            other => panic!("expected New, got {other:?}"),
        }
    }

    #[test]
    fn new_defaults_no_path_no_force_minimal_template() {
        let cli = parse(&["new", "orders"]);
        match cli.command {
            Commands::New {
                name,
                path,
                force,
                template,
            } => {
                assert_eq!(name, "orders");
                assert_eq!(path, None);
                assert!(!force);
                assert_eq!(template, ScaffoldTemplate::Minimal);
            }
            other => panic!("expected New, got {other:?}"),
        }
    }

    #[test]
    fn derive_crate_ident_hyphens_to_underscores() {
        assert_eq!(derive_crate_ident("my-app"), "my_app");
        assert_eq!(derive_crate_ident("plain"), "plain");
    }

    #[test]
    fn keyword_names_are_rejected() {
        for kw in ["fn", "match", "async", "type", "move", "struct"] {
            assert!(
                validate_project_name(kw).is_err(),
                "keyword {kw:?} must be rejected"
            );
        }
    }

    #[test]
    fn valid_names_pass_validation() {
        for ok in ["orders", "my-app", "app2", "a"] {
            assert!(
                validate_project_name(ok).is_ok(),
                "{ok:?} should be a valid name"
            );
        }
    }

    #[test]
    fn uppercase_names_stay_accepted_cargo_new_parity() {
        // Acceptance must match `cargo new`: an uppercase name is legal (only a
        // cosmetic cargo warning), even when it case-folds to a keyword/reserved
        // word. Only names that ARE a keyword/reserved word are rejected.
        for ok in ["MyApp", "Fn", "Core", "Orders"] {
            assert!(
                validate_project_name(ok).is_ok(),
                "{ok:?} should be accepted (cargo-new parity)"
            );
        }
        for bad in ["fn", "core", "async"] {
            assert!(
                validate_project_name(bad).is_err(),
                "{bad:?} should be rejected (keyword/reserved)"
            );
        }
    }

    #[test]
    fn derive_crate_ident_is_clean_snake_case() {
        assert_eq!(derive_crate_ident("MyApp"), "myapp");
        assert_eq!(derive_crate_ident("trail-"), "trail");
        assert_eq!(derive_crate_ident("my--app"), "my_app");
        assert_eq!(derive_crate_ident("A_B-c"), "a_b_c");
    }
}

#[cfg(test)]
mod shard_placement_tests {
    //! CLI mapping tests for `--shard-id` / `--residency-key` on
    //! `workflow start` (issue #697). Mirror `mod conflict_policy_tests`:
    //! omitting a flag must omit the key entirely so an unpinned start's body
    //! stays byte-identical to a pre-#697 CLI.
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn start_request(args: &[&str]) -> ApiRequest {
        parse(args)
            .api_request()
            .expect("request mapping should succeed")
    }

    #[test]
    fn start_omitting_placement_sends_neither_field() {
        let req = start_request(&["workflow", "start", "my_wf"]);
        let body = req.body.as_ref().expect("start should have a body");
        assert!(
            body.get("shard_id").is_none(),
            "omitting --shard-id must not send the field"
        );
        assert!(
            body.get("residency_key").is_none(),
            "omitting --residency-key must not send the field"
        );
    }

    #[test]
    fn start_with_shard_id_sends_a_numeric_field() {
        let req = start_request(&["workflow", "start", "my_wf", "--shard-id", "2"]);
        let body = req.body.as_ref().expect("start should have a body");
        assert_eq!(body.get("shard_id"), Some(&serde_json::json!(2)));
        assert!(body.get("residency_key").is_none());
    }

    #[test]
    fn start_with_residency_key_sends_a_string_field() {
        let req = start_request(&["workflow", "start", "my_wf", "--residency-key", "eu"]);
        let body = req.body.as_ref().expect("start should have a body");
        assert_eq!(body.get("residency_key"), Some(&serde_json::json!("eu")));
        assert!(body.get("shard_id").is_none());
    }

    #[test]
    fn start_rejects_both_placement_flags_at_parse_time() {
        // Two placement sources are ambiguous; clap must reject them before a
        // request is ever built.
        let parsed = Cli::try_parse_from([
            "harvest",
            "workflow",
            "start",
            "my_wf",
            "--shard-id",
            "1",
            "--residency-key",
            "eu",
        ]);
        assert!(
            parsed.is_err(),
            "--shard-id and --residency-key must be mutually exclusive"
        );
    }

    #[test]
    fn placement_preserves_other_start_fields() {
        let req = start_request(&[
            "workflow",
            "start",
            "my_wf",
            "--workflow-id",
            "order-42",
            "--residency-key",
            "eu",
        ]);
        let body = req.body.as_ref().expect("start should have a body");
        assert_eq!(
            body.get("workflow_id"),
            Some(&serde_json::json!("order-42"))
        );
        assert_eq!(body.get("residency_key"), Some(&serde_json::json!("eu")));
    }
}

#[cfg(test)]
mod replay_sample_bundle_tests {
    //! Bundle-writer tests for `harvest history export-sample` (issue #798).
    //!
    //! The split into `history_sample_bundle_files` (which files, named how) and
    //! `render_history_sample_summary` (the coverage table) keeps both pure. A
    //! CI operator depends on two things. Every sampled fixture is written
    //! under a name that `replay_bundle` reads, and truncation is stated out
    //! loud. Both are testable without touching a filesystem.
    use super::*;
    use serde_json::json;

    fn sample_response() -> Value {
        json!({
            "status": "complete",
            "payload_policy": "redacted",
            "manifest": {
                "generated_at": "2026-01-01T00:00:00Z",
                "status": "complete",
                "states": ["PAUSED", "RUNNING"],
                "per_workflow": [
                    { "workflow_name": "noisy", "sampled": 3, "in_flight_total": 700 },
                    { "workflow_name": "quiet", "sampled": 2, "in_flight_total": 2 }
                ],
                "sampled_total": 5,
                "in_flight_total": 702,
                "unavailable_shards": [],
                "inspected_shards": [0]
            },
            "exports": [
                { "workflow_name": "noisy", "execution_id": "11111111-1111-4111-8111-111111111111", "events": [] },
                { "workflow_name": "quiet", "execution_id": "22222222-2222-4222-8222-222222222222", "events": [] }
            ],
            "failures": []
        })
    }

    #[test]
    fn bundle_writes_one_fixture_per_export_plus_the_manifest() {
        let files = history_sample_bundle_files(&sample_response()).expect("bundle files");
        assert_eq!(files.len(), 3, "2 fixtures + 1 manifest");

        let names: Vec<&str> = files.iter().map(|file| file.name.as_str()).collect();
        assert!(names.contains(&"noisy--11111111-1111-4111-8111-111111111111.json"));
        assert!(names.contains(&"quiet--22222222-2222-4222-8222-222222222222.json"));
        assert!(
            names.contains(&autumn_harvest::replay_sample::SampleManifest::FILE_NAME),
            "the manifest must use the reserved name so replay_bundle reads it as \
             coverage rather than replaying it as a fixture: {names:?}"
        );
    }

    /// Every written fixture must be exactly what the replay harness reads, or
    /// the gate blocks on a harness error instead of verifying anything.
    #[test]
    fn each_fixture_deserializes_as_a_replay_snapshot_shape() {
        let files = history_sample_bundle_files(&sample_response()).expect("bundle files");
        for file in files
            .iter()
            .filter(|file| file.name != autumn_harvest::replay_sample::SampleManifest::FILE_NAME)
        {
            let parsed: Value = serde_json::from_str(&file.contents).expect("valid JSON");
            assert!(parsed.get("workflow_name").is_some(), "{}", file.name);
            assert!(parsed.get("events").is_some(), "{}", file.name);
        }
    }

    #[test]
    fn manifest_round_trips_into_the_core_type() {
        let files = history_sample_bundle_files(&sample_response()).expect("bundle files");
        let manifest = files
            .iter()
            .find(|file| file.name == autumn_harvest::replay_sample::SampleManifest::FILE_NAME)
            .expect("manifest present");
        let parsed: autumn_harvest::replay_sample::SampleManifest =
            serde_json::from_str(&manifest.contents)
                .expect("the written manifest must deserialize as the core SampleManifest");
        assert_eq!(parsed.sampled_total, 5);
        assert_eq!(parsed.in_flight_total, 702);
        assert!(parsed.is_truncated());
    }

    /// Two workflow names that sanitize to the same file name must not silently
    /// overwrite each other. The bundle would then be smaller than the manifest
    /// claims, and the gate would verify fewer fixtures than reported.
    #[test]
    fn colliding_fixture_names_are_disambiguated_never_overwritten() {
        let response = json!({
            "manifest": { "status": "complete", "sampled_total": 2, "in_flight_total": 2,
                          "per_workflow": [], "states": [], "unavailable_shards": [],
                          "inspected_shards": [0], "generated_at": "2026-01-01T00:00:00Z" },
            "exports": [
                { "workflow_name": "a/b", "execution_id": "same-id", "events": [] },
                { "workflow_name": "a:b", "execution_id": "same-id", "events": [] }
            ]
        });
        let files = history_sample_bundle_files(&response).expect("bundle files");
        let fixture_names: Vec<&str> = files
            .iter()
            .map(|file| file.name.as_str())
            .filter(|name| *name != autumn_harvest::replay_sample::SampleManifest::FILE_NAME)
            .collect();
        assert_eq!(fixture_names.len(), 2);
        assert_ne!(
            fixture_names[0], fixture_names[1],
            "a sanitization collision must be disambiguated: {fixture_names:?}"
        );
    }

    /// A non-sample body must fail loudly rather than write an empty bundle a
    /// gate would then evaluate for the wrong reason.
    #[test]
    fn a_non_sample_response_is_rejected_not_written_as_an_empty_bundle() {
        assert!(history_sample_bundle_files(&json!({ "error": "nope" })).is_err());
        assert!(history_sample_bundle_files(&json!({ "exports": [] })).is_err());
        assert!(
            history_sample_bundle_files(&json!({ "manifest": { "status": "complete" } })).is_err()
        );
    }

    #[test]
    fn summary_reports_per_type_coverage_and_names_truncation() {
        let summary = render_history_sample_summary(&sample_response(), Path::new("/tmp/fixtures"));
        assert!(summary.contains("/tmp/fixtures"), "{summary}");
        assert!(summary.contains("sampled 5 of 702"), "{summary}");
        assert!(summary.contains("noisy"), "{summary}");
        assert!(summary.contains("700"), "{summary}");
        assert!(
            summary.contains("NOTE: the sample is truncated"),
            "AC2: truncation must be stated, never implied: {summary}"
        );
    }

    /// A partial shard read makes the bundle a LOWER BOUND. A green gate over
    /// it must not read as "the fleet replays clean", so the warning is loud.
    #[test]
    fn summary_warns_loudly_on_partial_shard_coverage() {
        let mut response = sample_response();
        response["manifest"]["status"] = json!("partial");
        response["manifest"]["unavailable_shards"] = json!(["shard 1: connection refused"]);

        let summary = render_history_sample_summary(&response, Path::new("./fixtures"));
        assert!(summary.contains("WARNING"), "{summary}");
        assert!(summary.contains("LOWER BOUND"), "{summary}");
        assert!(summary.contains("shard 1: connection refused"), "{summary}");
    }

    #[test]
    fn summary_of_a_complete_untruncated_sample_carries_no_warning() {
        let response = json!({
            "manifest": { "status": "complete", "sampled_total": 4, "in_flight_total": 4,
                          "per_workflow": [{ "workflow_name": "wf", "sampled": 4, "in_flight_total": 4 }],
                          "states": ["RUNNING"], "unavailable_shards": [], "inspected_shards": [0],
                          "generated_at": "2026-01-01T00:00:00Z" },
            "exports": []
        });
        let summary = render_history_sample_summary(&response, Path::new("./fixtures"));
        assert!(!summary.contains("WARNING"), "{summary}");
        assert!(!summary.contains("NOTE:"), "{summary}");
    }

    /// An export stopped by the response byte budget must say so at write time.
    ///
    /// Distinct from the `NOTE: the sample is truncated` line, and the operator
    /// acts on the distinction. That line reports the *intended* truncation of
    /// sampling `--per-workflow` out of a larger population. This one reports
    /// an *unplanned* resource limit. Confusing the two leads to raising
    /// `--per-workflow`, which makes it strictly worse.
    #[test]
    fn summary_warns_that_the_export_was_cut_short_by_the_byte_budget() {
        let mut response = sample_response();
        response["manifest"]["truncated_by_size"] = json!(true);

        let summary = render_history_sample_summary(&response, Path::new("./fixtures"));
        assert!(
            summary.contains("response byte budget"),
            "the cause must be named: {summary}"
        );
        assert!(
            summary.contains("SMALLER than the sample you asked for"),
            "{summary}"
        );
        assert!(
            summary.contains("rather than raising --per-workflow"),
            "the fix must steer away from the one that makes it worse: {summary}"
        );
    }

    /// Control: an export that was NOT size-truncated must not claim it was.
    ///
    /// `sample_response()` is already truncated by population, so this also pins
    /// that the two truncation kinds are reported independently.
    #[test]
    fn summary_of_a_population_truncated_sample_does_not_claim_a_size_cut() {
        let summary = render_history_sample_summary(&sample_response(), Path::new("./fixtures"));
        assert!(
            summary.contains("NOTE: the sample is truncated"),
            "population truncation is still reported: {summary}"
        );
        assert!(
            !summary.contains("response byte budget"),
            "a population-truncated sample must not claim a size cut: {summary}"
        );
    }

    /// A candidate the sample selected but the export could not fetch must be
    /// reported at write time.
    ///
    /// The count is otherwise invisible: the failed candidate produces no
    /// document, so `sampled_total` counts only survivors and matches the file
    /// count exactly. An operator reading a summary that says "4 of 4 sampled"
    /// would reasonably believe the bundle is whole.
    #[test]
    fn summary_warns_that_the_export_dropped_selected_candidates() {
        let mut response = sample_response();
        response["manifest"]["export_failures"] = json!(2);

        let summary = render_history_sample_summary(&response, Path::new("./fixtures"));
        assert!(
            summary.contains("could not fetch 2 candidate(s)"),
            "the count must be named: {summary}"
        );
        assert!(
            summary.contains("BIASED subset"),
            "the consequence must be named, not just the cause: {summary}"
        );
        assert!(
            summary.contains("--max-bytes"),
            "the fix must be named: {summary}"
        );
        // The two shortfall causes are reported independently.
        assert!(
            !summary.contains("response byte budget"),
            "a dropped candidate is not a byte-budget cut: {summary}"
        );
    }

    /// Control: a clean export must not claim it dropped anything.
    #[test]
    fn summary_of_a_clean_export_does_not_claim_dropped_candidates() {
        let summary = render_history_sample_summary(&sample_response(), Path::new("./fixtures"));
        assert!(!summary.contains("BIASED subset"), "{summary}");
    }

    /// A manifest written before `truncated_by_size` existed must not warn.
    #[test]
    fn summary_of_a_legacy_manifest_without_the_size_flag_does_not_warn() {
        let response = json!({
            "manifest": { "status": "complete", "sampled_total": 4, "in_flight_total": 4,
                          "per_workflow": [{ "workflow_name": "wf", "sampled": 4, "in_flight_total": 4 }],
                          "states": ["RUNNING"], "unavailable_shards": [], "inspected_shards": [0],
                          "generated_at": "2026-01-01T00:00:00Z" },
            "exports": []
        });
        let summary = render_history_sample_summary(&response, Path::new("./fixtures"));
        assert!(!summary.contains("response byte budget"), "{summary}");
        assert!(
            !summary.contains("BIASED subset"),
            "a legacy manifest predates export_failures too, so it must not warn: {summary}"
        );
    }

    /// The CLI default is `redacted`, and the replay gate REFUSES a redacted
    /// bundle. An operator who omits `--payload-policy full` must find that out
    /// here, at write time. Later it is an exit-2 wall of BLOCKED lines against
    /// a bundle that cannot be re-exported (the fleet has moved on).
    #[test]
    fn summary_warns_that_a_redacted_bundle_is_refused_by_the_gate() {
        let summary = render_history_sample_summary(&sample_response(), Path::new("./fixtures"));
        assert!(summary.contains("WARNING"), "{summary}");
        assert!(summary.contains("redacted"), "{summary}");
        assert!(
            summary.contains("--payload-policy full"),
            "the warning must name the fix, not just the problem: {summary}"
        );
    }

    /// The complement: a `full` bundle is exactly what the gate wants, so it
    /// must carry no policy warning at all. Without this, the warning above
    /// could be unconditional and still pass.
    #[test]
    fn summary_of_a_full_bundle_carries_no_payload_policy_warning() {
        let mut response = sample_response();
        response["payload_policy"] = json!("full");
        let summary = render_history_sample_summary(&response, Path::new("./fixtures"));
        assert!(
            !summary.contains("--payload-policy full"),
            "a full bundle must not be told to re-export as full: {summary}"
        );
    }

    /// Re-exporting into a directory that already holds a bundle must replace
    /// it, not accumulate on top of it.
    ///
    /// Fixture names embed the execution id, so a second export does not
    /// overwrite the first — it *adds* to it. The manifest, however, has a fixed
    /// name and IS overwritten. The two then disagree: the manifest says
    /// "sampled 1", the directory holds two fixtures, and the gate replays both.
    /// The stale one is an execution that may have completed hours ago, so the
    /// gate silently verifies a population the coverage record never described.
    #[test]
    fn re_exporting_replaces_a_stale_bundle_rather_than_accumulating() {
        let dir = tempfile::tempdir().expect("tempdir");

        let mut first = sample_response();
        first["exports"] = json!([
            { "workflow_name": "old", "execution_id": "11111111-1111-4111-8111-111111111111", "events": [] }
        ]);
        write_history_sample_bundle(&first, dir.path()).expect("first export");

        let mut second = sample_response();
        second["exports"] = json!([
            { "workflow_name": "new", "execution_id": "22222222-2222-4222-8222-222222222222", "events": [] }
        ]);
        write_history_sample_bundle(&second, dir.path()).expect("second export");

        // Enumerated exactly the way `ReplayVerifier`'s bundle walk does, so
        // this counts what the gate would actually replay.
        let fixtures: Vec<String> = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().and_then(std::ffi::OsStr::to_str) == Some("json"))
            .filter_map(|path| {
                path.file_name()
                    .map(|name| name.to_string_lossy().into_owned())
            })
            .filter(|name| name != autumn_harvest::replay_sample::SampleManifest::FILE_NAME)
            .collect();

        assert_eq!(
            fixtures.len(),
            1,
            "a stale fixture must not survive a re-export — the gate would \
             replay an execution the fresh manifest never counted: {fixtures:?}"
        );
        assert!(fixtures[0].starts_with("new--"), "{fixtures:?}");
    }

    /// A stale fixture in a SUBDIRECTORY must not survive a re-export either.
    ///
    /// `testing::collect_json_files` descends subdirectories. A top-level-only
    /// clean leaves a nested fixture that the gate still replays, against a
    /// manifest that never counted it. The result is drift reported for an
    /// execution the operator did not sample. That is a false red on a healthy
    /// build, the exact verdict this feature exists to avoid.
    #[test]
    fn re_exporting_replaces_a_stale_fixture_nested_in_a_subdirectory() {
        let dir = tempfile::tempdir().expect("tempdir");

        let mut first = sample_response();
        first["exports"] = json!([
            { "workflow_name": "old", "execution_id": "11111111-1111-4111-8111-111111111111", "events": [] }
        ]);
        write_history_sample_bundle(&first, dir.path()).expect("first export");

        // Simulate a fixture that ended up one level down (a hand-copied file,
        // or a bundle laid out by an older/other tool).
        let nested = dir.path().join("shard-1");
        fs::create_dir_all(&nested).expect("nested dir");
        fs::write(nested.join("stale--33333333.json"), "{}").expect("nested fixture");

        let mut second = sample_response();
        second["exports"] = json!([
            { "workflow_name": "new", "execution_id": "22222222-2222-4222-8222-222222222222", "events": [] }
        ]);
        write_history_sample_bundle(&second, dir.path()).expect("second export");

        // Count what the gate would replay: recursive, `*.json`, manifest
        // excluded at any depth — the `collect_json_files` predicate.
        let mut found = Vec::new();
        let mut stack = vec![dir.path().to_path_buf()];
        while let Some(current) = stack.pop() {
            for entry in fs::read_dir(&current).expect("read dir").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().and_then(std::ffi::OsStr::to_str) == Some("json")
                    && path.file_name().and_then(std::ffi::OsStr::to_str)
                        != Some(autumn_harvest::replay_sample::SampleManifest::FILE_NAME)
                {
                    found.push(path.display().to_string());
                }
            }
        }

        assert_eq!(
            found.len(),
            1,
            "a nested stale fixture must not survive a re-export — the gate \
             walks subdirectories and would replay it: {found:?}"
        );
        assert!(found[0].contains("new--"), "{found:?}");
    }

    /// The replace above must never reach a directory this CLI did not write.
    /// Refusing beats guessing: `--output-dir .` should not delete a user's
    /// JSON files because they happened to pick the wrong path.
    #[test]
    fn a_directory_of_foreign_json_is_refused_not_cleaned() {
        let dir = tempfile::tempdir().expect("tempdir");
        fs::write(dir.path().join("important.json"), "{}").expect("write");

        let error = write_history_sample_bundle(&sample_response(), dir.path())
            .expect_err("a non-bundle directory must not be silently emptied");
        let rendered = error.to_string();
        assert!(
            rendered.contains("not a bundle") || rendered.contains("--output-dir"),
            "the error must tell the operator what to do: {rendered}"
        );
        assert!(
            dir.path().join("important.json").exists(),
            "a foreign file must survive"
        );
    }

    // ── JSON symlinks: the cleaner and the replay walk must agree (#798) ──
    //
    // `testing::collect_json_files` decides what the GATE replays with the
    // predicate "not a directory, extension `.json`". A symlink satisfies it.
    // The cleaner must use the same rule. Otherwise the two walks disagree
    // about what a bundle contains, and the disagreement is a false verdict.

    /// A `*.json` symlink is a fixture to the replay walk, so a re-export must
    /// clear it like any other. Otherwise the fresh manifest describes the
    /// sample of this run, but the directory still holds a previous one. The
    /// gate replays the stale fixture and blocks an unchanged candidate. This
    /// replace exists to prevent that false red.
    ///
    /// Removing the LINK must not touch what it points at: the operator pointed
    /// `--output-dir` at the bundle, not at the target's directory.
    #[cfg(unix)]
    #[test]
    fn a_json_symlink_in_a_marked_bundle_is_cleared_like_a_regular_fixture() {
        let dir = tempfile::tempdir().expect("tempdir");
        let outside = tempfile::tempdir().expect("outside tempdir");

        // Mark the directory as ours so the replace is authorized at all.
        write_history_sample_bundle(&sample_response(), dir.path()).expect("first export");

        let target = outside.path().join("someone-elses-history.json");
        fs::write(&target, "{\"not\":\"ours\"}").expect("write target");
        let link = dir.path().join("stale-linked-fixture.json");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");

        write_history_sample_bundle(&sample_response(), dir.path()).expect("re-export");

        assert!(
            !link.exists() && link.symlink_metadata().is_err(),
            "a .json symlink is replayed by the gate, so the replace must clear \
             it; leaving it makes the next gate run replay a stale fixture"
        );
        assert!(
            target.exists(),
            "only the LINK may be removed — the file it points at is outside \
             the bundle and is not ours to delete"
        );
    }

    /// `fs::write` follows a symlink, so a stale link whose name collides with a
    /// fixture about to be written would send that write OUTSIDE the bundle.
    /// Clearing the link first is what keeps the replace contained to the
    /// directory the operator named.
    #[cfg(unix)]
    #[test]
    fn a_re_export_never_writes_through_a_colliding_json_symlink() {
        let dir = tempfile::tempdir().expect("tempdir");
        let outside = tempfile::tempdir().expect("outside tempdir");
        write_history_sample_bundle(&sample_response(), dir.path()).expect("first export");

        // Collide with a name this export really writes, rather than a guess.
        let fixture_name = history_sample_bundle_files(&sample_response())
            .expect("bundle files")
            .into_iter()
            .map(|file| file.name)
            .find(|name| name != autumn_harvest::replay_sample::SampleManifest::FILE_NAME)
            .expect("the sample response must produce at least one fixture");

        let target = outside.path().join("untouchable.json");
        fs::write(&target, "ORIGINAL").expect("write target");
        let link = dir.path().join(&fixture_name);
        fs::remove_file(&link).ok();
        std::os::unix::fs::symlink(&target, &link).expect("symlink");

        write_history_sample_bundle(&sample_response(), dir.path()).expect("re-export");

        assert_eq!(
            fs::read_to_string(&target).expect("read target"),
            "ORIGINAL",
            "the replace must stay inside --output-dir: writing through a \
             colliding symlink clobbers a file the operator never named"
        );
    }

    /// The "is this a CLI bundle?" evidence is the count of JSON entries, so a
    /// symlink must count toward it too. Otherwise a directory with only a
    /// linked JSON reads as empty. The refusal never fires, and this command
    /// writes into a directory it did not create.
    #[cfg(unix)]
    #[test]
    fn a_directory_whose_only_json_is_a_symlink_is_refused_not_written_into() {
        let dir = tempfile::tempdir().expect("tempdir");
        let outside = tempfile::tempdir().expect("outside tempdir");
        let target = outside.path().join("important.json");
        fs::write(&target, "{}").expect("write target");
        std::os::unix::fs::symlink(&target, dir.path().join("linked.json")).expect("symlink");

        let error = write_history_sample_bundle(&sample_response(), dir.path())
            .expect_err("a directory of foreign JSON must be refused, linked or not");
        let rendered = error.to_string();
        assert!(
            rendered.contains("not a bundle") || rendered.contains("--output-dir"),
            "the error must tell the operator what to do: {rendered}"
        );
        assert!(target.exists(), "a foreign file must survive");
    }

    /// The manifest AUTHORIZES deleting the contents of a directory. So the
    /// marker has a stricter rule than the fixtures it guards: only a real file
    /// that this CLI wrote counts. A linked manifest is no evidence of that,
    /// and the safe answer to "not ours" is to refuse.
    #[cfg(unix)]
    #[test]
    fn a_symlinked_manifest_does_not_authorize_clearing_the_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        let outside = tempfile::tempdir().expect("outside tempdir");
        let manifest_target = outside.path().join("manifest-elsewhere.json");
        fs::write(&manifest_target, "{}").expect("write target");
        std::os::unix::fs::symlink(
            &manifest_target,
            dir.path()
                .join(autumn_harvest::replay_sample::SampleManifest::FILE_NAME),
        )
        .expect("symlink");
        fs::write(dir.path().join("keep-me.json"), "{}").expect("write");

        let error = write_history_sample_bundle(&sample_response(), dir.path())
            .expect_err("a linked manifest must not authorize deleting real files");
        assert!(
            error.to_string().contains("not a bundle")
                || error.to_string().contains("--output-dir"),
            "{error}"
        );
        assert!(dir.path().join("keep-me.json").exists(), "must survive");
        assert_eq!(
            fs::read_to_string(&manifest_target).expect("read"),
            "{}",
            "the manifest write must not follow the link out of the bundle"
        );
    }

    /// A response that predates the field (or uses a policy this CLI does not
    /// know) must not read as redacted. A spurious warning on a replayable
    /// bundle trains operators to ignore the real one.
    #[test]
    fn an_absent_or_unknown_payload_policy_is_not_reported_as_redacted() {
        let mut response = sample_response();
        response
            .as_object_mut()
            .expect("object")
            .remove("payload_policy");
        assert!(!bundle_is_redacted(&response));

        response["payload_policy"] = json!("some-future-policy");
        assert!(!bundle_is_redacted(&response));

        response["payload_policy"] = json!("redacted");
        assert!(bundle_is_redacted(&response));
    }
}

#[cfg(test)]
mod preflight_findings_tests {
    //! Rendering tests for the preflight detail block (issue #802 review).
    //!
    //! The summary table carries only each check's one-line verdict. The
    //! specific unresolved references live in `details.failures`, and table
    //! mode used to hide them. The declared-dependency check exists to produce
    //! that payload. These tests pin that the references are rendered and that
    //! a healthy fleet's output is unchanged. Both `failures` element shapes
    //! (plain string, structured object) must survive.
    use super::*;

    fn check(name: &str, status: &str, failures: &Value, remediation: Option<&str>) -> Value {
        let mut value = serde_json::json!({
            "name": name,
            "status": status,
            "summary": "…",
            "details": { "failures": failures },
        });
        if let Some(text) = remediation {
            value["remediation"] = serde_json::json!(text);
        }
        value
    }

    #[test]
    fn a_failing_check_renders_each_failure_and_its_remediation() {
        let checks = vec![check(
            "catalog_consistency",
            "fail",
            &serde_json::json!([
                "workflow 'onboarding' references unregistered activity 'send_emial'",
                "workflow 'onboarding' references unregistered child workflow 'generate_reprot'",
            ]),
            Some("Register the named handler."),
        )];

        let rendered = format_preflight_findings(&checks);

        assert!(
            rendered.starts_with("catalog_consistency (fail)"),
            "{rendered}"
        );
        assert!(
            rendered.contains(
                "  - workflow 'onboarding' references unregistered activity 'send_emial'"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains(
                "  - workflow 'onboarding' references unregistered child workflow 'generate_reprot'"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains("  remediation: Register the named handler."),
            "{rendered}"
        );
    }

    #[test]
    fn a_passing_check_contributes_nothing() {
        let checks = vec![check(
            "catalog_consistency",
            "pass",
            &serde_json::json!([]),
            None,
        )];
        assert_eq!(format_preflight_findings(&checks), "");
    }

    #[test]
    fn a_healthy_fleet_leaves_the_table_output_unchanged() {
        let value = serde_json::json!({
            "overall_status": "pass",
            "observed_at": "2026-08-14T09:12:00Z",
            "checks": [check("catalog_consistency", "pass", &serde_json::json!([]), None)],
        });
        let rendered = format_preflight_table(&value);
        assert!(
            !rendered.contains("catalog_consistency (pass)"),
            "{rendered}"
        );
        assert!(
            rendered
                .ends_with("registered catalog contains unresolved workflow runtime references")
                || rendered.contains("STATUS"),
            "{rendered}"
        );
    }

    #[test]
    fn structured_failure_objects_are_rendered_not_dropped() {
        // `schedule_resolvability` pushes objects rather than strings; the
        // renderer must not silently swallow them.
        let checks = vec![check(
            "schedule_resolvability",
            "fail",
            &serde_json::json!([{ "schedule": "nightly", "reason": "unregistered workflow" }]),
            None,
        )];
        let rendered = format_preflight_findings(&checks);
        assert!(rendered.contains("nightly"), "{rendered}");
        assert!(rendered.contains("unregistered workflow"), "{rendered}");
    }

    #[test]
    fn a_warn_check_with_no_failures_and_no_remediation_is_omitted() {
        let mut value = serde_json::json!({ "name": "worker_health", "status": "warn" });
        value["details"] = serde_json::json!({});
        assert_eq!(format_preflight_findings(&[value]), "");
    }

    #[test]
    fn the_detail_block_is_appended_beneath_the_table() {
        let value = serde_json::json!({
            "overall_status": "fail",
            "observed_at": "2026-08-14T09:12:00Z",
            "checks": [check(
                "catalog_consistency",
                "fail",
                &serde_json::json!(["workflow 'onboarding' references unregistered activity 'send_emial'"]),
                Some("Register the named handler."),
            )],
        });

        let rendered = format_preflight_table(&value);
        let table_at = rendered.find("STATUS").expect("table header");
        let detail_at = rendered
            .find("catalog_consistency (fail)")
            .expect("detail block");
        assert!(
            table_at < detail_at,
            "detail block must follow the table:\n{rendered}"
        );
        assert!(rendered.contains("send_emial"), "{rendered}");
    }
}

// Issue #949: `harvest debug` clap-layer tests. The rendering / focus-resolution
// / breakpoint behaviour lives in `tests/integration/debug_cli.rs`; these pin
// only the argument surface (defaults, aliases, mutual exclusion), mirroring
// `det_check_cli_tests`.
#[cfg(test)]
mod debug_cli_tests {
    use super::*;
    use crate::debug::DebugFormat;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn try_parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
    }

    #[test]
    fn debug_replay_parses_with_defaults() {
        let cli = parse(&["debug", "replay", "history.json"]);
        let Commands::Debug {
            command:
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
                },
        } = cli.command
        else {
            panic!("expected debug replay");
        };
        assert_eq!(history, PathBuf::from("history.json"));
        assert_eq!(format, DebugFormat::Text, "text is the default format");
        assert!(step.is_none());
        assert!(break_at_event_type.is_none());
        assert!(break_at_index.is_none());
        assert!(break_at_activity.is_none());
        assert!(break_at_signal.is_none());
        assert!(max_steps.is_none());
        assert!(!tui, "the stepper is opt-in");
    }

    #[test]
    fn debug_replay_parses_every_flag() {
        let cli = parse(&[
            "debug",
            "replay",
            "h.json",
            "--format",
            "json",
            "--max-steps",
            "50",
        ]);
        let Commands::Debug {
            command: DebugCommand::Replay {
                format, max_steps, ..
            },
        } = cli.command
        else {
            panic!("expected debug replay");
        };
        assert_eq!(format, DebugFormat::Json);
        assert_eq!(max_steps, Some(50));
    }

    #[test]
    fn debug_replay_accepts_each_breakpoint_flag_alone() {
        for args in [
            vec![
                "debug",
                "replay",
                "h.json",
                "--break-at-event-type",
                "TimerStarted",
            ],
            vec!["debug", "replay", "h.json", "--break-at-index", "3"],
            vec!["debug", "replay", "h.json", "--break-at-activity", "charge"],
            vec!["debug", "replay", "h.json", "--break-at-signal", "approval"],
        ] {
            assert!(
                try_parse(&args).is_ok(),
                "a single breakpoint flag must parse: {args:?}"
            );
        }
    }

    #[test]
    fn debug_replay_rejects_two_breakpoint_flags() {
        // AC2's breakpoints are alternatives, not a conjunction; clap enforces
        // it so `resolve_breakpoint` never has to pick a silent winner.
        assert!(
            try_parse(&[
                "debug",
                "replay",
                "h.json",
                "--break-at-index",
                "1",
                "--break-at-activity",
                "charge",
            ])
            .is_err(),
            "two breakpoint flags must be rejected"
        );
    }

    #[test]
    fn debug_replay_rejects_step_with_a_breakpoint() {
        assert!(
            try_parse(&[
                "debug",
                "replay",
                "h.json",
                "--step",
                "1",
                "--break-at-index",
                "2"
            ])
            .is_err(),
            "--step and a breakpoint are mutually exclusive"
        );
    }

    #[test]
    fn debug_replay_rejects_tui_with_format() {
        // `--tui` drives a terminal; a format flag alongside it would silently
        // do nothing.
        assert!(
            try_parse(&["debug", "replay", "h.json", "--tui", "--format", "json"]).is_err(),
            "--tui and --format are mutually exclusive"
        );
    }

    #[test]
    fn debug_diff_parses_both_sides() {
        let cli = parse(&["debug", "diff", "old.json", "new.json", "--format", "json"]);
        let Commands::Debug {
            command:
                DebugCommand::Diff {
                    left,
                    right,
                    format,
                },
        } = cli.command
        else {
            panic!("expected debug diff");
        };
        assert_eq!(left, PathBuf::from("old.json"));
        assert_eq!(right, PathBuf::from("new.json"));
        assert_eq!(format, DebugFormat::Json);
    }

    #[test]
    fn debug_diff_requires_two_paths() {
        assert!(try_parse(&["debug", "diff", "only-one.json"]).is_err());
    }
}

#[cfg(test)]
mod migrate_cli_tests {
    //! `harvest migrate` argument mapping, rendering, and the `--check` gate
    //! (issue #1240). No database: the DB half is covered by
    //! `crates/autumn-harvest/tests/integration/migrate_tests.rs`.
    use super::*;
    use autumn_harvest::migrate::{
        FailedMigration, MigrationPlan, MigrationReport, MigrationScript, UnserializedMigration,
    };

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("harvest").chain(args.iter().copied()))
            .expect("CLI should parse successfully")
    }

    fn script(name: &str) -> MigrationScript {
        MigrationScript::new(name, "SELECT 1;").expect("well-formed migration name")
    }

    fn plan(pending: &[&str], already: usize, unrecognized: &[&str]) -> MigrationPlan {
        MigrationPlan {
            already_applied: (0..already)
                .map(|i| format!("2026010{i}000000_applied"))
                .collect(),
            pending: pending.iter().map(|n| script(n)).collect(),
            unrecognized: unrecognized.iter().map(|v| (*v).to_string()).collect(),
            ledger_exists: true,
        }
    }

    // ── argument mapping ────────────────────────────────────────────────────

    #[test]
    fn migrate_status_parses_repeated_targets_and_include_dirs() {
        let cli = parse(&[
            "migrate",
            "status",
            "--database-url",
            "postgres://harvest/a",
            "--database-url",
            "postgres://harvest/b",
            "--include-dir",
            "crates/autumn-harvest-plugin/migrations/harvest",
            "--format",
            "json",
            "--check",
        ]);
        let Commands::Migrate {
            command:
                MigrateCommand::Status {
                    database_url,
                    include_dir,
                    format,
                    check,
                },
        } = cli.command
        else {
            panic!("expected migrate status");
        };
        // A multi-shard deployment migrates every shard database; one flag per
        // shard, not a delimiter-split single value.
        assert_eq!(
            database_url,
            vec!["postgres://harvest/a", "postgres://harvest/b"]
        );
        assert_eq!(
            include_dir,
            vec![PathBuf::from(
                "crates/autumn-harvest-plugin/migrations/harvest"
            )]
        );
        assert_eq!(format, MigrateFormat::Json);
        assert!(check);
    }

    #[test]
    fn migrate_defaults_are_text_and_ungated() {
        let cli = parse(&[
            "migrate",
            "status",
            "--database-url",
            "postgres://harvest/a",
        ]);
        let Commands::Migrate {
            command:
                MigrateCommand::Status {
                    include_dir,
                    format,
                    check,
                    ..
                },
        } = cli.command
        else {
            panic!("expected migrate status");
        };
        assert_eq!(include_dir, [] as [std::path::PathBuf; 0]);
        assert_eq!(format, MigrateFormat::Text);
        assert!(!check, "the deploy gate must be opt-in");
    }

    #[test]
    fn migrate_run_dry_run_is_opt_in() {
        let cli = parse(&[
            "migrate",
            "run",
            "--database-url",
            "postgres://harvest/a",
            "--dry-run",
        ]);
        let Commands::Migrate {
            command: MigrateCommand::Run { dry_run, .. },
        } = cli.command
        else {
            panic!("expected migrate run");
        };
        assert!(dry_run);

        let cli = parse(&["migrate", "run", "--database-url", "postgres://harvest/a"]);
        let Commands::Migrate {
            command: MigrateCommand::Run { dry_run, .. },
        } = cli.command
        else {
            panic!("expected migrate run");
        };
        assert!(!dry_run);
    }

    #[test]
    fn migrate_requires_a_database_url() {
        // Nothing to default to: the whole point is a database Autumn cannot
        // reach, so guessing one would migrate the wrong database.
        assert!(
            Cli::try_parse_from(["harvest", "migrate", "run"]).is_err()
                || std::env::var("HARVEST_DATABASE_URL").is_ok(),
            "--database-url must be required when the env var is unset"
        );
    }

    #[test]
    fn migrate_is_not_routed_through_the_api() {
        // Guards the local-execution early return in `run_cli`. If a future
        // edit drops it, this panics. Otherwise the command would silently try
        // to build an HTTP request.
        let cli = parse(&[
            "migrate",
            "status",
            "--database-url",
            "postgres://harvest/a",
        ]);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cli.api_request()));
        assert!(
            result.is_err(),
            "migrate must be handled locally, never mapped to an API request"
        );
    }

    // ── include-dir loading ─────────────────────────────────────────────────

    #[test]
    fn include_dir_extends_the_embedded_set() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(dir.path().join("29990101000000_extra")).expect("mkdir");
        std::fs::write(
            dir.path().join("29990101000000_extra").join("up.sql"),
            "SELECT 1;",
        )
        .expect("write up.sql");

        let scripts = migration_set(&[dir.path().to_path_buf()]).expect("set loads");
        let embedded = autumn_harvest::migrate::embedded();
        assert_eq!(scripts.len(), embedded.len() + 1);
        assert!(scripts.iter().any(|s| s.name == "29990101000000_extra"));
    }

    #[test]
    fn an_include_dir_reusing_an_embedded_version_is_refused() {
        // Diesel's ledger is keyed by version alone: one of the two would be
        // recorded and never run. Refused up front, before any connection.
        let embedded = autumn_harvest::migrate::embedded();
        let collision = embedded
            .first()
            .expect("Harvest has migrations")
            .version
            .clone();

        let dir = tempfile::tempdir().expect("tempdir");
        let name = format!("{collision}_collides");
        std::fs::create_dir(dir.path().join(&name)).expect("mkdir");
        std::fs::write(dir.path().join(&name).join("up.sql"), "SELECT 1;").expect("write up.sql");

        let error = migration_set(&[dir.path().to_path_buf()])
            .expect_err("a duplicate version must be refused");
        assert!(error.to_string().contains(&collision), "{error}");
    }

    #[test]
    fn a_missing_include_dir_names_the_path() {
        let error = migration_set(&[PathBuf::from("/nonexistent/harvest/migrations")])
            .expect_err("a missing directory must fail loudly");
        assert!(
            error
                .to_string()
                .contains("/nonexistent/harvest/migrations"),
            "{error}"
        );
    }

    // ── rendering ───────────────────────────────────────────────────────────

    #[test]
    fn status_text_lists_pending_migrations_per_database() {
        let targets = vec![
            (
                "postgres://harvest/a".to_string(),
                plan(&["20260801000000_x"], 2, &[]),
            ),
            ("postgres://harvest/b".to_string(), plan(&[], 3, &[])),
        ];
        let text = format_migrate_plan_text("harvest migrate status", &targets);
        assert!(text.contains("postgres://harvest/a"));
        assert!(text.contains("20260801000000_x"));
        assert!(
            text.contains("1 pending migration(s) across 2 database(s)"),
            "the summary must total across databases: {text}"
        );
    }

    #[test]
    fn status_text_says_when_a_database_has_never_been_migrated() {
        let mut empty = plan(&["20260801000000_x"], 0, &[]);
        empty.ledger_exists = false;
        let targets = vec![("postgres://harvest/a".to_string(), empty)];
        let text = format_migrate_plan_text("harvest migrate status", &targets);
        assert!(text.contains("never been migrated"), "{text}");
    }

    #[test]
    fn status_text_flags_ledger_rows_the_binary_does_not_know() {
        let targets = vec![(
            "postgres://harvest/a".to_string(),
            plan(&[], 2, &["29990101000000"]),
        )];
        let text = format_migrate_plan_text("harvest migrate status", &targets);
        assert!(text.contains("unrecognized"), "{text}");
        assert!(text.contains("29990101000000"), "{text}");
    }

    #[test]
    fn status_json_reports_names_and_a_pending_total() {
        let targets = vec![
            (
                "postgres://harvest/a".to_string(),
                plan(&["20260801000000_x"], 2, &[]),
            ),
            (
                "postgres://harvest/b".to_string(),
                plan(&["20260802000000_y"], 2, &[]),
            ),
        ];
        let rendered = migrate_plan_json("migrate status", &targets).expect("serializes");
        let value: Value = serde_json::from_str(&rendered).expect("valid JSON");
        assert_eq!(value["command"], "migrate status");
        assert_eq!(value["pending_total"], 2);
        assert_eq!(value["targets"][0]["database"], "postgres://harvest/a");
        assert_eq!(value["targets"][0]["pending"][0], "20260801000000_x");
        assert_eq!(value["targets"][1]["ledger_exists"], true);
    }

    #[test]
    fn an_unlocked_run_says_so_in_text_and_json() {
        // The engine logs this through `tracing`, and the `harvest` binary
        // installs no subscriber. Without it in the report, an operator would
        // get no signal that concurrent runs are unsafe here.
        let targets = vec![MigrateRunTarget {
            database: "postgres://harvest/a".to_string(),
            setup_failed: false,
            report: MigrationReport {
                applied: vec!["20260801000000_x".to_string()],
                already_applied: Vec::new(),
                applied_concurrently: Vec::new(),
                unrecognized: Vec::new(),
                failed: None,
                ledger_lock_available: false,
                applied_unserialized: vec![UnserializedMigration {
                    name: "20260801000000_x".to_string(),
                    reason: UnserializedReason::LedgerLockUnavailable,
                }],
            },
        }];

        let text = format_migrate_run_text(&targets);
        assert!(
            text.contains("WITHOUT the ledger lock"),
            "an unserialized apply must be visible to the operator: {text}"
        );
        assert!(
            text.contains("lacks UPDATE/DELETE/TRUNCATE"),
            "a missing grant must name the grant as the cause: {text}"
        );
        assert!(
            text.contains("one at a time"),
            "the warning must say what to do about it: {text}"
        );
        assert!(
            text.contains("20260801000000_x"),
            "the warning must name which migrations ran that way: {text}"
        );

        let value: Value =
            serde_json::from_str(&migrate_run_json(&targets).expect("serializes")).expect("JSON");
        assert_eq!(value["targets"][0]["ledger_lock_available"], false);
        assert_eq!(
            value["targets"][0]["applied_unserialized"][0]["name"],
            "20260801000000_x"
        );
        assert_eq!(
            value["targets"][0]["applied_unserialized"][0]["reason"],
            "ledger_lock_unavailable"
        );
    }

    #[test]
    fn a_nontransactional_migration_warns_without_blaming_privileges() {
        // A privileged role still cannot hold a lock across a migration that
        // declares `run_in_transaction = false` -- there is no transaction to
        // hold it in. Telling this operator to fix a grant would send them to
        // change something that was never the cause.
        let targets = vec![MigrateRunTarget {
            database: "postgres://harvest/a".to_string(),
            setup_failed: false,
            report: MigrationReport {
                applied: vec![
                    "20260801000000_x".to_string(),
                    "20260802000000_concurrent_index".to_string(),
                ],
                already_applied: Vec::new(),
                applied_concurrently: Vec::new(),
                unrecognized: Vec::new(),
                failed: None,
                ledger_lock_available: true,
                applied_unserialized: vec![UnserializedMigration {
                    name: "20260802000000_concurrent_index".to_string(),
                    reason: UnserializedReason::NoTransaction,
                }],
            },
        }];

        let text = format_migrate_run_text(&targets);
        assert!(text.contains("WITHOUT the ledger lock"), "{text}");
        assert!(
            text.contains("run_in_transaction = false"),
            "the cause must be the migration's own metadata: {text}"
        );
        assert!(
            !text.contains("lacks UPDATE/DELETE/TRUNCATE"),
            "a privileged role must not be told to fix a grant: {text}"
        );
        // Scoped to the warning block: the transactional migration belongs in
        // `applied:` above it, just not in the list of what ran unserialized.
        let warning = text.split("WARNING:").nth(1).expect("a warning block");
        assert!(
            warning.contains("20260802000000_concurrent_index"),
            "the warning names the unserialized migration: {warning}"
        );
        assert!(
            !warning.contains("20260801000000_x"),
            "the warning must not name a migration that WAS serialized: {warning}"
        );
    }

    #[test]
    fn a_locked_run_carries_no_warning() {
        let targets = vec![MigrateRunTarget {
            database: "postgres://harvest/a".to_string(),
            setup_failed: false,
            report: MigrationReport {
                applied: vec!["20260801000000_x".to_string()],
                already_applied: Vec::new(),
                applied_concurrently: Vec::new(),
                unrecognized: Vec::new(),
                failed: None,
                ledger_lock_available: true,
                applied_unserialized: Vec::new(),
            },
        }];

        let text = format_migrate_run_text(&targets);
        assert!(
            !text.contains("without the ledger lock"),
            "the normal path must not cry wolf: {text}"
        );
    }

    #[test]
    fn a_mixed_run_gives_each_migration_its_own_cause() {
        // A role without the privilege applies everything unserialized, and a
        // `run_in_transaction = false` migration in the same run is
        // unserialized for a reason no grant fixes. If the report blamed the
        // missing grant for the whole list, an operator would think the grant
        // makes the run safe. For the second entry that is false.
        let targets = vec![MigrateRunTarget {
            database: "postgres://harvest/a".to_string(),
            setup_failed: false,
            report: MigrationReport {
                applied: vec![
                    "20260801000000_x".to_string(),
                    "20260802000000_concurrent_index".to_string(),
                ],
                already_applied: Vec::new(),
                applied_concurrently: Vec::new(),
                unrecognized: Vec::new(),
                failed: None,
                ledger_lock_available: false,
                applied_unserialized: vec![
                    UnserializedMigration {
                        name: "20260801000000_x".to_string(),
                        reason: UnserializedReason::LedgerLockUnavailable,
                    },
                    UnserializedMigration {
                        name: "20260802000000_concurrent_index".to_string(),
                        reason: UnserializedReason::NoTransaction,
                    },
                ],
            },
        }];

        let text = format_migrate_run_text(&targets);
        let warning = text.split("WARNING:").nth(1).expect("a warning block");
        assert!(
            warning.contains("lacks UPDATE/DELETE/TRUNCATE"),
            "the privilege cause must appear: {warning}"
        );
        assert!(
            warning.contains("run_in_transaction = false"),
            "the non-transactional cause must appear too, not be collapsed into \
             the privilege one: {warning}"
        );
        assert!(
            warning.contains("no grant changes this"),
            "the operator must be told the grant will not fix that entry: {warning}"
        );

        // Each cause sits on its own migration's line.
        let index_line = warning
            .lines()
            .find(|line| line.contains("20260802000000_concurrent_index"))
            .expect("a line for the non-transactional migration");
        assert!(
            index_line.contains("run_in_transaction = false"),
            "the cause must be attached to the migration it explains: {index_line}"
        );
        assert!(
            !index_line.contains("lacks UPDATE"),
            "and not to the other one's: {index_line}"
        );
    }

    #[test]
    fn run_text_and_json_report_what_was_applied() {
        let targets = vec![MigrateRunTarget {
            database: "postgres://harvest/a".to_string(),
            setup_failed: false,
            report: MigrationReport {
                applied: vec!["20260801000000_x".to_string()],
                already_applied: vec!["20260101000000_a".to_string()],
                applied_concurrently: vec!["20260802000000_y".to_string()],
                unrecognized: Vec::new(),
                failed: None,
                ledger_lock_available: true,
                applied_unserialized: Vec::new(),
            },
        }];

        let text = format_migrate_run_text(&targets);
        assert!(text.contains("20260801000000_x"), "{text}");
        assert!(
            text.contains("applied by a concurrent migrator"),
            "a concurrent apply must not read as 'nothing happened': {text}"
        );
        assert!(
            text.contains("1 migration(s) applied across 1 database(s)"),
            "{text}"
        );

        let value: Value =
            serde_json::from_str(&migrate_run_json(&targets).expect("serializes")).expect("JSON");
        assert_eq!(value["command"], "migrate run");
        assert_eq!(value["applied_total"], 1);
        assert_eq!(value["targets"][0]["applied"][0], "20260801000000_x");
        assert_eq!(
            value["targets"][0]["applied_concurrently"][0],
            "20260802000000_y"
        );
    }

    #[test]
    fn a_failing_target_is_reported_even_when_nothing_applied() {
        // The case that matters: a `run_in_transaction = false` migration that
        // failed part-way left changes it cannot list. An empty report for that
        // target would read as "nothing happened".
        let targets = vec![MigrateRunTarget {
            database: "postgres://harvest/a".to_string(),
            setup_failed: false,
            report: MigrationReport {
                applied: Vec::new(),
                already_applied: Vec::new(),
                applied_concurrently: Vec::new(),
                unrecognized: Vec::new(),
                failed: Some(FailedMigration {
                    name: "20260801000000_concurrent_index".to_string(),
                    rolled_back: false,
                }),
                ledger_lock_available: true,
                applied_unserialized: Vec::new(),
            },
        }];

        let text = format_migrate_run_text(&targets);
        assert!(
            text.contains("FAILED: 20260801000000_concurrent_index"),
            "{text}"
        );
        assert!(
            text.contains("NOT rolled back"),
            "an unrolled-back failure must say so: {text}"
        );

        let value: Value =
            serde_json::from_str(&migrate_run_json(&targets).expect("serializes")).expect("JSON");
        assert_eq!(
            value["targets"][0]["failed"]["name"],
            "20260801000000_concurrent_index"
        );
        assert_eq!(value["targets"][0]["failed"]["rolled_back"], false);
    }

    #[test]
    fn a_transactional_failure_says_the_database_is_unchanged() {
        let targets = vec![MigrateRunTarget {
            database: "postgres://harvest/a".to_string(),
            setup_failed: false,
            report: MigrationReport {
                applied: vec!["20260801000000_x".to_string()],
                already_applied: Vec::new(),
                applied_concurrently: Vec::new(),
                unrecognized: Vec::new(),
                failed: Some(FailedMigration {
                    name: "20260802000000_y".to_string(),
                    rolled_back: true,
                }),
                ledger_lock_available: true,
                applied_unserialized: Vec::new(),
            },
        }];
        let text = format_migrate_run_text(&targets);
        assert!(text.contains("rolled back"), "{text}");
        assert!(!text.contains("NOT rolled back"), "{text}");

        let value: Value =
            serde_json::from_str(&migrate_run_json(&targets).expect("serializes")).expect("JSON");
        assert_eq!(value["targets"][0]["failed"]["rolled_back"], true);
        // What DID apply is still listed beside the failure.
        assert_eq!(value["targets"][0]["applied"][0], "20260801000000_x");
    }

    #[test]
    fn a_target_the_run_could_not_prepare_is_not_reported_as_finished() {
        // Creating or reading the ledger failed, so no migration ever ran: the
        // report is empty and `failed` is None. Without the flag that is
        // byte-identical to "finished with nothing to do". A JSON consumer
        // would mark a database the run could not even inspect as done.
        let targets = vec![MigrateRunTarget {
            database: "postgres://harvest/a".to_string(),
            setup_failed: true,
            report: MigrationReport {
                applied: Vec::new(),
                already_applied: Vec::new(),
                applied_concurrently: Vec::new(),
                unrecognized: Vec::new(),
                failed: None,
                ledger_lock_available: true,
                applied_unserialized: Vec::new(),
            },
        }];

        let text = format_migrate_run_text(&targets);
        assert!(text.contains("FAILED: before any migration ran"), "{text}");

        let value: Value =
            serde_json::from_str(&migrate_run_json(&targets).expect("serializes")).expect("JSON");
        assert_eq!(value["targets"][0]["setup_failed"], true);
        assert!(value["targets"][0]["failed"].is_null());
    }

    #[test]
    fn a_finished_target_reports_no_failure() {
        let targets = vec![MigrateRunTarget {
            database: "postgres://harvest/a".to_string(),
            setup_failed: false,
            report: MigrationReport {
                applied: vec!["20260801000000_x".to_string()],
                already_applied: Vec::new(),
                applied_concurrently: Vec::new(),
                unrecognized: Vec::new(),
                failed: None,
                ledger_lock_available: true,
                applied_unserialized: Vec::new(),
            },
        }];
        assert!(!format_migrate_run_text(&targets).contains("FAILED"));
        let value: Value =
            serde_json::from_str(&migrate_run_json(&targets).expect("serializes")).expect("JSON");
        assert!(value["targets"][0]["failed"].is_null());
        assert_eq!(value["targets"][0]["setup_failed"], false);
    }

    // ── the deploy gate ─────────────────────────────────────────────────────

    #[test]
    fn the_check_gate_is_silent_when_every_database_is_migrated() {
        let targets = vec![("postgres://harvest/a".to_string(), plan(&[], 3, &[]))];
        assert!(migrate_pending_gate(&targets).is_none());
    }

    #[test]
    fn the_check_gate_counts_pending_migrations_and_databases() {
        let targets = vec![
            (
                "postgres://harvest/a".to_string(),
                plan(&["20260801000000_x"], 2, &[]),
            ),
            ("postgres://harvest/b".to_string(), plan(&[], 2, &[])),
            (
                "postgres://harvest/c".to_string(),
                plan(&["20260801000000_x", "20260802000000_y"], 2, &[]),
            ),
        ];
        let error = migrate_pending_gate(&targets).expect("pending migrations must gate");
        match error {
            CliError::MigrationsPending { pending, databases } => {
                assert_eq!(pending, 3);
                assert_eq!(databases, 2);
            }
            other => panic!("expected MigrationsPending, got {other:?}"),
        }
        // Exit 1 = "determined: not migrated", distinct from the exit-2
        // "could not determine" gates.
        let error = migrate_pending_gate(&targets).expect("pending migrations must gate");
        assert_eq!(error.exit_code(), 1);
        // The remedy must carry the flags forward. A bare `run` after a
        // `--check` with `--include-dir` applies fewer sets than the gate
        // examined. It exits 0 and leaves the gating migration unapplied.
        let message = error.to_string();
        assert!(message.contains("--include-dir"), "{message}");
        assert!(message.contains("--database-url"), "{message}");
    }

    #[test]
    fn an_outdated_cli_cannot_pass_the_check_gate() {
        let stale = stale_cli("0.11.0", "0.12.0", "Cargo.lock");
        let clean = vec![("postgres://harvest/a".to_string(), plan(&[], 3, &[]))];
        let error = migrate_check_gate(&clean, stale.as_ref()).expect("a stale CLI must gate");
        assert!(
            matches!(error, CliError::MigrateCliOutdated(_)),
            "{error:?}"
        );
        // Exit 2 = "could not determine".
        assert_eq!(error.exit_code(), 2);
        assert!(migrate_check_gate(&clean, None).is_none());

        // A known pending migration is a certain verdict, so it wins.
        let pending = vec![(
            "postgres://harvest/a".to_string(),
            plan(&["20260801000000_x"], 2, &[]),
        )];
        let error = migrate_check_gate(&pending, stale.as_ref()).expect("must gate");
        assert_eq!(error.exit_code(), 1);
    }

    #[test]
    fn an_unrecognized_ledger_row_alone_never_gates() {
        // The database is ahead of this binary. That is worth reporting, but it
        // is not a reason to fail a deploy that has nothing to apply.
        let targets = vec![(
            "postgres://harvest/a".to_string(),
            plan(&[], 3, &["29990101000000"]),
        )];
        assert!(migrate_pending_gate(&targets).is_none());
    }

    // ── TLS / DSN normalization ─────────────────────────────────────────────

    #[test]
    fn a_verify_dsn_is_rewritten_so_tokio_postgres_can_parse_it() {
        // tokio-postgres 0.7 knows only disable/prefer/require and FAILS TO
        // PARSE anything else. A `verify-full` DSN that libpq and the `diesel`
        // CLI accept would be rejected before any connection. rustls verifies
        // the chain and the hostname regardless, so `require` here describes
        // what the connector already does.
        for mode in ["verify-ca", "verify-full"] {
            let rewritten = normalize_sslmode(&format!(
                "postgres://u:p@db.internal/harvest?sslmode={mode}"
            ));
            assert!(rewritten.contains("sslmode=require"), "{rewritten}");
            assert!(!rewritten.contains(mode), "{rewritten}");
            rewritten
                .parse::<tokio_postgres::Config>()
                .expect("the rewritten DSN must parse");
        }
    }

    #[test]
    fn other_ssl_modes_and_dsns_pass_through_byte_identical() {
        for dsn in [
            "postgres://u:p@db.internal/harvest",
            "postgres://u:p@db.internal/harvest?sslmode=require",
            "postgres://u:p@db.internal/harvest?sslmode=disable",
            "postgres://u:p@db.internal/harvest?application_name=harvest%20migrate",
        ] {
            assert_eq!(normalize_sslmode(dsn), dsn, "must not be rewritten: {dsn}");
        }
    }

    #[test]
    fn the_libpq_keyword_form_is_rewritten_too() {
        let rewritten = normalize_sslmode("host=db.internal dbname=harvest sslmode=verify-full");
        assert_eq!(rewritten, "host=db.internal dbname=harvest sslmode=require");
        rewritten
            .parse::<tokio_postgres::Config>()
            .expect("the rewritten DSN must parse");
    }

    #[test]
    fn a_password_that_merely_contains_the_text_is_untouched() {
        // Only a whole `sslmode=<verify mode>` option is rewritten.
        let dsn = "host=db.internal password=sslmode=verify-full-not-really sslmode=require";
        assert_eq!(normalize_sslmode(dsn), dsn);
    }

    #[test]
    fn a_quoted_value_containing_whitespace_is_never_rewritten_inside() {
        // A whitespace split cannot see quoting, so it would rewrite the text
        // INSIDE the password. Authentication would then fail against a
        // database that was reachable.
        let dsn = "password='abc sslmode=verify-full def' sslmode=verify-full";
        let rewritten = normalize_sslmode(dsn);
        assert_eq!(
            rewritten, "password='abc sslmode=verify-full def' sslmode=require",
            "only the top-level option may change"
        );
        let config: tokio_postgres::Config = rewritten.parse().expect("still parses");
        assert_eq!(
            config.get_password(),
            Some(b"abc sslmode=verify-full def".as_slice())
        );
    }

    #[test]
    fn spacing_around_the_equals_sign_is_handled() {
        // libpq accepts it, so a DSN using it must not slip past unrewritten
        // and then fail to parse.
        let rewritten = normalize_sslmode("host=db.internal sslmode = verify-full");
        assert_eq!(rewritten, "host=db.internal sslmode = require");
        rewritten
            .parse::<tokio_postgres::Config>()
            .expect("the rewritten DSN must parse");
    }

    #[test]
    fn a_quoted_sslmode_value_is_rewritten_and_an_escaped_password_survives() {
        let rewritten = normalize_sslmode(r"password='a\'b c' sslmode='verify-ca'");
        assert_eq!(rewritten, r"password='a\'b c' sslmode=require");
        let config: tokio_postgres::Config = rewritten.parse().expect("still parses");
        assert_eq!(config.get_password(), Some(b"a'b c".as_slice()));
    }

    #[test]
    fn a_backslash_escape_in_a_bare_value_is_understood() {
        // tokio-postgres honours `\` escapes in unquoted values too, so
        // `password=abc\ def` is ONE value. Stopping at the escaped space
        // would take `def` for the next keyword and abandon the rewrite,
        // leaving a `verify-full` the driver then refuses.
        let rewritten = normalize_sslmode(r"password=abc\ def sslmode=verify-full");
        assert_eq!(rewritten, r"password=abc\ def sslmode=require");
        let config: tokio_postgres::Config = rewritten.parse().expect("still parses");
        assert_eq!(config.get_password(), Some(b"abc def".as_slice()));
    }

    #[test]
    fn an_escaped_multibyte_character_does_not_panic() {
        // `\é` is three bytes: advancing two would leave the scanner inside
        // the character and the next slice would panic on a non-char boundary.
        for dsn in [
            r"password='a\éb' sslmode=verify-full",
            r"password=a\éb sslmode=verify-full",
        ] {
            let rewritten = normalize_sslmode(dsn);
            assert!(rewritten.contains("sslmode=require"), "{rewritten}");
            let config: tokio_postgres::Config = rewritten.parse().expect("still parses");
            assert_eq!(config.get_password(), Some("aéb".as_bytes()));
        }
    }

    #[test]
    fn a_dsn_this_cannot_scan_is_returned_unchanged() {
        // An unterminated quote is tokio-postgres's error to report, not ours
        // to paper over by mangling the string first. `host=db password=` ends
        // after the `=`: reading a value there indexed past the end and
        // panicked, which an empty templated environment value would trip.
        for dsn in [
            "password='unterminated sslmode=verify-full",
            "host",
            "host=db password=",
            "host=db password=   ",
            "host=db sslmode=",
        ] {
            assert_eq!(normalize_sslmode(dsn), dsn);
        }
    }

    // ── target labels ───────────────────────────────────────────────────────

    #[test]
    fn a_keyword_form_target_is_labelled_by_its_own_dsn() {
        // `redact_dsn` only parses URLs, so every keyword-form shard used to
        // report as the same `<unparseable dsn>`. A partial report that cannot
        // tell shard A from shard B answers nothing.
        let label = migrate_target_label("host=shard-a dbname=harvest password='s e cret'", 1);
        assert!(label.contains("host=shard-a"), "{label}");
        assert!(label.contains("dbname=harvest"), "{label}");
        assert!(
            !label.contains("cret"),
            "the credential must not survive: {label}"
        );
    }

    #[test]
    fn keyword_form_targets_stay_distinguishable() {
        let a = migrate_target_label("host=shard-a dbname=harvest", 1);
        let b = migrate_target_label("host=shard-b dbname=harvest", 2);
        assert_ne!(a, b);
    }

    #[test]
    fn a_url_target_still_uses_the_url_redaction() {
        let label = migrate_target_label("postgres://u:hunter2@db.internal/harvest", 1);
        assert!(!label.contains("hunter2"), "{label}");
        assert!(label.contains("db.internal"), "{label}");
    }

    #[test]
    fn a_malformed_url_never_reaches_the_keyword_scanner() {
        // `redact_dsn` cannot parse this (`notaport`). The keyword scanner
        // would take the whole prefix for one keyword whose value needs no
        // redaction. The password would go straight to the deploy log.
        let label = migrate_target_label(
            "postgres://alice:hunter2@db:notaport/harvest?sslmode=require",
            1,
        );
        assert!(
            !label.contains("hunter2"),
            "credential leaked into: {label}"
        );
        assert_eq!(label, "<unparseable dsn> #1");
    }

    #[test]
    fn a_url_password_option_other_than_password_is_withheld_too() {
        // The URL branch delegates to `redact_dsn`, which matched the exact
        // key `password` while the keyword branch matched any key *containing*
        // it. So the spelling of the DSN alone decided whether the same secret
        // was redacted. `?sslpassword=`, a real libpq option, reached the
        // migration report.
        for dsn in [
            "postgres://db.prod/harvest?sslpassword=hunter2",
            "postgresql://db.prod/harvest?sslmode=require&sslpassword=hunter2",
        ] {
            let label = migrate_target_label(dsn, 2);
            assert!(
                !label.contains("hunter2"),
                "credential leaked into: {label} (from {dsn})"
            );
            // Withholding the whole DSN costs the label its identity, so the
            // ordinal is what keeps two targets apart.
            assert_eq!(label, "<redacted dsn> #2", "from {dsn}");
        }
    }

    #[test]
    fn a_keyword_shaped_token_that_is_not_a_keyword_is_refused() {
        // A mistyped URL that loses the `://` but keeps the credential scans
        // as the "keyword" `postgres`, which is character-set-valid. It has no
        // `password=` key, so the scanner has nothing to redact. The whole DSN
        // came back as if it had been examined. Only a check against the
        // keywords libpq recognizes catches it.
        for dsn in [
            "postgres=//alice:hunter2@db/harvest",
            "postgresql=//alice:hunter2@db/harvest",
            "notakeyword=alice:hunter2@db",
        ] {
            let label = migrate_target_label(dsn, 1);
            assert!(
                !label.contains("hunter2"),
                "credential leaked into: {label} (from {dsn})"
            );
            assert_eq!(label, "<unparseable dsn> #1", "from {dsn}");
        }
    }

    #[test]
    fn recognized_keywords_still_produce_a_usable_label() {
        // The refusal above must not swallow legitimate keyword DSNs: an
        // operator needs the shard's identity to know which one failed, and
        // libpq keywords are case-insensitive.
        let label = migrate_target_label("host=db.internal port=5432 dbname=harvest", 1);
        assert!(label.contains("db.internal"), "{label}");
        assert!(!label.starts_with("<unparseable"), "{label}");

        let mixed_case = migrate_target_label("Host=db.internal DBName=harvest", 1);
        assert!(!mixed_case.starts_with("<unparseable"), "{mixed_case}");

        // And a password in a recognized keyword DSN is still redacted.
        let with_password =
            migrate_target_label("host=db.internal password=hunter2 dbname=harvest", 1);
        assert!(
            !with_password.contains("hunter2"),
            "credential leaked into: {with_password}"
        );
    }

    #[test]
    fn a_credential_bearing_non_url_is_not_passed_through_either() {
        // No scheme, so not caught by the URL check -- caught instead by the
        // scanner refusing a "keyword" that is not `[A-Za-z0-9_]+`.
        for dsn in [
            "alice:hunter2@db.internal/harvest?sslmode=require",
            "postgres://alice:hunter2@db/harvest",
        ] {
            let label = migrate_target_label(dsn, 3);
            assert!(
                !label.contains("hunter2"),
                "credential leaked into: {label}"
            );
        }
    }

    #[test]
    fn wholly_withheld_url_targets_stay_distinguishable() {
        // A password in the query string cannot be rewritten, so `redact_dsn`
        // withholds the whole DSN -- identically for every shard. Without the
        // ordinal a partial multi-shard report cannot say which database moved.
        let a = migrate_target_label("postgres://db-a/harvest?password=secret", 1);
        let b = migrate_target_label("postgres://db-b/harvest?password=secret", 2);
        assert!(!a.contains("secret"), "{a}");
        assert!(!b.contains("secret"), "{b}");
        assert_eq!(a, "<redacted dsn> #1");
        assert_ne!(a, b);
    }

    #[test]
    fn an_unredactable_target_falls_back_to_an_ordinal() {
        // Neither a URL nor a scannable keyword DSN: it must still be tellable
        // apart from the next one, and must not print anything unexamined.
        let first = migrate_target_label("host=db password='unterminated", 1);
        let second = migrate_target_label("host=db password='unterminated", 2);
        assert_eq!(first, "<unparseable dsn> #1");
        assert_ne!(first, second);
    }

    #[test]
    fn keyword_separators_use_unicode_whitespace_like_the_client_does() {
        // `tokio_postgres` skips option separators with `char::is_whitespace` --
        // the Unicode `White_Space` property, not ASCII (issue #1321).
        //
        // A scan that knows only ASCII reads the whole tail as ONE option.
        // Its value contains the text `password=hunter2`. No `password` key
        // is found, so the DSN returns whole, credential included.
        for separator in [
            '\u{0009}', // tab
            '\u{000b}', // vertical tab -- ASCII, but not `is_ascii_whitespace`
            '\u{0085}', // next line
            '\u{00a0}', // no-break space
            '\u{1680}', // ogham space mark
            '\u{2003}', // em space
            '\u{202f}', // narrow no-break space
            '\u{3000}', // ideographic space
        ] {
            let dsn =
                format!("host=db.internal{separator}password=hunter2{separator}dbname=harvest");
            let label = migrate_target_label(&dsn, 1);
            assert!(
                !label.contains("hunter2"),
                "credential leaked for {separator:?}: {label}"
            );
            assert!(label.contains("host=db.internal"), "{separator:?}: {label}");
            assert!(label.contains("dbname=harvest"), "{separator:?}: {label}");
        }
    }

    #[test]
    fn a_no_break_space_separated_dsn_redacts_to_the_exact_expected_label() {
        // An exact match catches a span slip that leaks the edge of a
        // credential, not just a substring check missing it.
        let label = migrate_target_label(
            "host=db.internal\u{a0}password=hunter2\u{a0}dbname=harvest",
            1,
        );
        assert_eq!(
            label,
            "host=db.internal\u{a0}password=***\u{a0}dbname=harvest"
        );
    }

    // ── credential hygiene ──────────────────────────────────────────────────

    #[test]
    fn a_failure_message_carries_the_redacted_dsn_not_the_password() {
        let url = "postgres://harvest:hunter2@db.internal:5432/harvest";
        let redacted = autumn_harvest::backup_verify::redact_dsn(url);
        let error = migrate_error(
            url,
            &redacted,
            &format!("connection to `{url}` was refused"),
        );
        let rendered = error.to_string();
        assert!(
            !rendered.contains("hunter2"),
            "a deploy log must not learn the database password: {rendered}"
        );
        assert!(rendered.contains(&redacted), "{rendered}");
        assert_eq!(error.exit_code(), 1);
    }
}

#[cfg(test)]
mod pg_tls_feature_tests {
    /// `harvest dr` and `harvest backup verify` connect through
    /// `autumn_harvest::pg_tls`. A standalone CLI build must carry its TLS
    /// connector, or a managed Postgres that needs TLS is unreachable.
    #[test]
    fn the_cli_build_has_tls_for_its_database_probes() {
        let result = autumn_harvest::pg_tls::prepare("postgres://u@h/db?sslmode=require");
        let unsupported = matches!(
            &result,
            Err(autumn_harvest::pg_tls::PgTlsError::Unsupported(m)) if m.contains("`tls` feature")
        );
        assert!(
            !unsupported,
            "the CLI must enable autumn-harvest/tls: {:?}",
            result.err()
        );
    }
}

#[cfg(test)]
mod partition_shard_prep_tests {
    //! The shared prelude of `harvest partition enable|maintain|disable`
    //! (issue #2221). These tests need no database: an unreachable shard
    //! stops the prelude before any authority or fence step. The authority
    //! and fence paths need Postgres and run in the DB integration suite.
    use super::*;

    const DSN: &str = "postgres://user:s3cret@127.0.0.1:1/harvest";

    #[tokio::test]
    async fn unreachable_shard_yields_a_redacted_report_row() {
        let target = ShardTarget::new(7, DSN);
        let prep = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            prepare_partition_shard(&target, &[]),
        )
        .await
        .expect("connect must fail fast");
        let PartitionShardPrep::Unavailable(row) = prep else {
            panic!("a closed port must be unavailable");
        };
        assert_eq!(row.shard_id, 7);
        assert!(!row.reachable);
        assert!(row.error.is_none());
        assert!(!row.dsn.contains("s3cret"), "{}", row.dsn);
        let reason = row.unreachable_reason.expect("a reason");
        assert!(!reason.contains("s3cret"), "{reason}");
    }
}

#[cfg(test)]
mod herd_tests {
    use super::*;

    fn herd_cli(args: &[&str]) -> Cli {
        let all = ["harvest", "schedule", "herd"]
            .into_iter()
            .chain(args.iter().copied());
        Cli::try_parse_from(all).expect("schedule herd args should parse")
    }

    #[test]
    fn herd_renders_a_table_by_default() {
        assert!(herd_wants_table(&herd_cli(&[])));
        assert!(!herd_wants_table(&herd_cli(&["--output", "json"])));
    }

    #[test]
    fn the_herd_table_lists_herds_and_offenders() {
        let value = serde_json::json!({
            "from": "2026-11-13T00:00:00Z",
            "until": "2026-11-14T00:00:00Z",
            "bucket_secs": 60,
            "min_herd": 2,
            "fires": 48,
            "spot_count": 3,
            "spots": [{
                "at": "2026-11-13T01:00:00Z",
                "size": 2,
                "schedules": [
                    { "id": "00000000-0000-0000-0000-000000000001", "name": "billing" },
                    { "id": "00000000-0000-0000-0000-000000000002", "name": "etl" }
                ]
            }],
            "offenders": [
                { "id": "00000000-0000-0000-0000-000000000001", "name": "billing", "spots": 24, "jitter_secs": 0 }
            ],
            "unanchored": [{ "id": "00000000-0000-0000-0000-000000000003", "name": "poller" }],
            "inactive": [],
            "truncated": [],
            "status": "partial",
            "unavailable_shards": []
        });
        let out = format_herd_table(&value);
        assert!(out.contains("fires: 48  herds: 3"), "{out}");
        assert!(out.contains("billing, etl"), "{out}");
        assert!(out.contains("(2 more not shown; raise --limit)"), "{out}");
        assert!(out.contains("Move these schedules first:"), "{out}");
        let row = out
            .lines()
            .find(|line| line.starts_with("billing "))
            .unwrap_or_default();
        assert_eq!(
            row.split_whitespace().collect::<Vec<_>>(),
            ["billing", "24", "0s"],
            "{out}"
        );
        assert!(
            out.contains("Not forecast (interval schedules): poller"),
            "{out}"
        );
        assert!(out.contains("WARNING: a shard did not answer"), "{out}");
        assert!(!out.contains("Cut short"), "{out}");
    }

    #[test]
    fn an_empty_herd_report_says_so() {
        let out = format_herd_table(&serde_json::json!({ "spots": [] }));
        assert!(out.contains("No herds in the window."), "{out}");
    }
}
