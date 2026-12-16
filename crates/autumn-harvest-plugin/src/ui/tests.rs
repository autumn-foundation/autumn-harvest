//! Unit tests of the dashboard.

use super::DEFAULT_DLQ_PAGE_SIZE;
use super::DEFAULT_PAGE_SIZE;
use super::MAX_PAGE_SIZE;
use super::build_routing::layout_build_routing;
use super::build_routing::render_build_routing_page;
use super::common::badge_class;
use super::common::json_card;
use super::common::layout;
use super::common::state_badge;
use super::common::url_encode;
use super::dag::DagUiSummary;
use super::dag::dag_detail_relative_url;
use super::dag::dag_run_shard;
use super::dag::render_dag_retry_confirm;
use super::dag::resolve_dag_run_selection;
use super::dag_render::build_graph_layout;
use super::dag_render::dag_node_status_fill;
use super::dag_render::dag_node_status_icon;
use super::dag_render::dag_node_status_label;
use super::dag_render::dag_retry_commit_redirect;
use super::dag_render::dag_retry_success_flash;
use super::dag_render::format_run_duration;
use super::dag_render::layout_dag_detail;
use super::dag_render::merge_dag_schedule_row;
use super::dag_render::node_retry_offered;
use super::dag_render::render_dag_list;
use super::dag_render::render_dag_node_panel;
use super::dag_render::render_dag_run_graph_svg;
use super::dag_render::render_dag_run_rows;
use super::dag_render::schedule_expr_for_ui_summary;
use super::dead_letters::DeadLetterUiFilterRaw;
use super::dead_letters::parse_dead_letter_task_kind_filter;
use super::dead_letters::parse_dead_letter_time_filter;
use super::dead_letters::parse_shard_id_filter;
use super::dead_letters_render::build_dead_letter_query_string;
use super::dead_letters_render::dead_letter_task_kind_label;
use super::dead_letters_render::dlq_summary_drilldown_href;
use super::dead_letters_render::layout_dead_letters;
use super::dead_letters_render::render_dead_letter_bulk_actions;
use super::dead_letters_render::render_dead_letter_filters;
use super::dead_letters_render::render_dead_letter_pagination;
use super::dead_letters_render::render_dead_letters_page;
use super::forms::BannerState;
use super::forms::BlockedOnData;
use super::forms::BuildRoutingActionEcho;
use super::forms::DeadLetterTaskKind;
use super::forms::DeadLetterUiFilters;
use super::forms::WorkerFleetStats;
use super::forms::WorkflowActionEcho;
use super::forms::determine_banner_state;
use super::forms::set_policy_failure_redirect;
use super::forms::set_policy_operation_id;
use super::forms::set_policy_ramp_id;
use super::router::harvest_ui_router;
use super::schedule_actions::parse_schedule_bulk_filters;
use super::schedule_actions::schedule_bulk_redirect_to;
use super::schedule_actions::schedule_redirect_from;
use super::schedule_actions::schedule_return_to_path;
use super::schedule_backfill::BackfillFormEcho;
use super::schedule_backfill::BackfillFormParams;
use super::schedule_backfill::render_schedule_backfill_confirm;
use super::schedule_backfill::render_schedule_backfill_form;
use super::schedule_drilldown::SCHEDULE_PREVIEW_DEFAULT_COUNT;
use super::schedule_drilldown::ScheduleRunsView;
use super::schedule_drilldown::parse_schedule_preview_count_query_field;
use super::schedule_drilldown::parse_schedule_runs_limit_query_field;
use super::schedule_drilldown::render_schedule_preview_page;
use super::schedule_drilldown::render_schedule_runs_page;
use super::schedules::DEFAULT_SCHEDULE_PAGE_SIZE;
use super::schedules::ScheduleBulkParams;
use super::schedules::ScheduleHealthFilter;
use super::schedules::ScheduleKindFilter;
use super::schedules::SchedulePausedFilter;
use super::schedules::ScheduleUiFilterRaw;
use super::schedules::ScheduleUiFilters;
use super::schedules::schedule_health;
use super::schedules::schedule_health_at;
use super::schedules::schedule_is_bounded_out;
use super::schedules::schedule_is_resumable;
use super::schedules::sort_schedule_rows;
use super::schedules_render::build_schedule_query_string;
use super::schedules_render::layout_schedules;
use super::schedules_render::render_schedule_bulk_actions;
use super::schedules_render::render_schedule_filters;
use super::schedules_render::render_schedule_health_badges;
use super::schedules_render::render_schedule_pagination;
use super::schedules_render::render_schedule_table;
use super::schedules_render::render_schedules_page;
use super::schedules_render::schedule_bounded_runs_label;
use super::schedules_render::schedule_catchup_label;
use super::schedules_render::schedule_health_summary;
use super::schedules_render::schedule_kind_distribution;
use super::schedules_render::schedule_next_fire_cell;
use super::schedules_render::schedule_overlap_label;
use super::schedules_render::schedule_state_badge;
use super::timeline::GanttAxis;
use super::timeline::MAX_RENDER_STEPS;
use super::timeline::SegKind;
use super::timeline::TIMELINE_LANES;
use super::timeline::format_ms;
use super::timeline::nd_marker_markup;
use super::timeline::pause_band_markup;
use super::timeline::render_timeline_body;
use super::timeline::render_timeline_gantt;
use super::timeline::render_timeline_rollup;
use super::timeline::slowest_step_index;
use super::timeline::span_segments;
use super::timeline::step_kind_lane_label;
use super::timeline::step_outcome_fill;
use super::timeline::step_outcome_label;
use super::timeline::x_scale;
use super::workers::PausedQueueBannerRow;
use super::workers::merge_paused_queue_banner_rows;
use super::workers::parse_worker_stale_filter;
use super::workers::parse_worker_status_filter;
use super::workers::render_paused_queues_banner;
use super::workers::scan_paused_queues;
use super::workers_render::build_worker_query_string;
use super::workers_render::layout_workers;
use super::workers_render::relative_time;
use super::workers_render::render_worker_filters;
use super::workers_render::render_worker_pagination;
use super::workers_render::render_worker_table;
use super::workers_render::worker_status_badge;
use super::workflow_actions::parse_reset_to_event_id;
use super::workflow_actions::pause_flash_message;
use super::workflow_actions::resume_flash_message;
use super::workflow_detail::archived_history_hint;
use super::workflow_detail::caller_is_harvest_admin;
use super::workflow_detail::decode_workflow_detail_rendered_fields;
use super::workflow_detail_render::WorkflowLogsPanelData;
use super::workflow_detail_render::event_human_label;
use super::workflow_detail_render::render_workflow_detail;
use super::workflow_detail_render::render_workflow_detail_live;
use super::workflow_detail_render::workflow_detail_href;
use super::workflow_list::ListFilterField;
use super::workflow_list::parse_dag_node_query_field;
use super::workflow_list::parse_jump_event_query_field;
use super::workflow_list::parse_limit_query_field;
use super::workflow_list::parse_page_query_field;
use super::workflow_list::parse_refresh_query_field;
use super::workflow_list::parse_started_bound;
use super::workflow_list::resolve_workflow_detail_event_page;
use super::workflow_list_render::build_query_string;
use super::workflow_list_render::render_filters;
use super::workflow_list_render::render_workflow_list;
use crate::api::DagRetryFailure;
use crate::api::DagRetryResponse;
use crate::api::HarvestApiRuntime;
use crate::api::HarvestApiState;
use crate::dag_graph::DagNodeStatus;
use crate::dag_graph::DagRunNode;
use autumn_harvest::Schedule;
use autumn_harvest::ShardRouter;
use autumn_harvest::build_routing::BuildCompatEntry;
use autumn_harvest::build_routing::BuildPolicy;
use autumn_harvest::build_routing::BuildReachability;
use autumn_harvest::models::HarvestEvent;
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::models::HarvestSignal;
use autumn_harvest::models::TaskQueueItem;
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use jiff::Timestamp;
use maud::html;
use serde_json::Value;
use std::sync::Arc;

mod archived_history_hint_tests {
    use super::*;

    struct WriteOnly;

    impl autumn_harvest::HistoryArchiver for WriteOnly {
        fn archive(
            &self,
            _doc: &autumn_harvest::history_export::HistoryExportDocument,
        ) -> autumn_harvest::ArchiverFuture<'_> {
            Box::pin(async { Ok(()) })
        }
    }

    fn state(with_archiver: bool) -> HarvestApiState {
        let runtime = HarvestApiRuntime::new(
            Arc::new(autumn_harvest::worker::HandlerRegistry::new(vec![], vec![])),
            Arc::new(autumn_harvest::scheduler::DagCatalog::default()),
            Arc::new(Vec::new()),
            None,
            Vec::new(),
            autumn_harvest::scheduler::SchedulerMonitor::offline(),
            crate::api::HarvestRetentionRuntime::disabled(
                autumn_harvest::RetentionConfig::default(),
            ),
            ShardRouter::single(),
        );
        let runtime = if with_archiver {
            runtime.with_history_archiver(Arc::new(WriteOnly))
        } else {
            runtime
        };
        let state = HarvestApiState::new();
        state.install(runtime);
        state
    }

    async fn body(response: axum::response::Response) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    const ID: &str = "0190a1b2-0000-7000-8000-000000000001";

    /// Issue #1983: an admin who opens a pruned run gets a link to the archive.
    #[tokio::test]
    async fn admin_404_links_to_the_archive() {
        let err = AutumnError::not_found_msg("workflow execution");
        let response = archived_history_hint(&state(true), ID, err, true);
        assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
        let html = body(response).await;
        assert!(
            html.contains(&format!("href=\"{ID}/archived-history\"")),
            "{html}"
        );
    }

    #[tokio::test]
    async fn no_link_without_an_archiver_or_for_a_non_admin() {
        for (with_archiver, is_admin) in [(false, true), (true, false)] {
            let err = AutumnError::not_found_msg("workflow execution");
            let response = archived_history_hint(&state(with_archiver), ID, err, is_admin);
            assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
            assert!(!body(response).await.contains("archived-history"));
        }
    }

    #[tokio::test]
    async fn a_token_principal_counts_as_admin() {
        let token = crate::api_token::TokenPrincipal {
            id: uuid::Uuid::nil(),
            scope: crate::api_token::TokenScope::Read,
            tenant: None,
        };
        assert!(caller_is_harvest_admin(&state(true), Some(token), None, None).await);
        assert!(!caller_is_harvest_admin(&state(true), None, None, None).await);
    }

    /// The role layer admits a role on every Vantage `GET` by its scope.
    /// A role that reached the detail page can open the archive page.
    #[tokio::test]
    async fn a_role_principal_counts_as_admin() {
        let role = crate::roles::RolePrincipal::new(vec!["viewer".to_string()]);
        assert!(caller_is_harvest_admin(&state(true), None, Some(role), None).await);
    }

    #[tokio::test]
    async fn other_errors_pass_through() {
        let err = AutumnError::service_unavailable_msg("pool down");
        let response = archived_history_hint(&state(true), ID, err, true);
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
    }
}

/// GREEN -- the fix under test (Snag repro, boundary tour on
/// `jump_event`). The fix in #1627 handles a non-numeric `jump_event`.
/// It also handles a small negative one (`-5`, see
/// `resolve_workflow_detail_event_page_clamps_a_negative_jump_event_to_zero`).
/// But `resolve_workflow_detail_event_page`'s prior `(jump - 1).max(0)`
/// still overflowed on `i64::MIN`. `i64::MIN - 1` cannot be
/// represented. A debug build panicked on that instead of degrading,
/// the default for `cargo test` and `cargo dev`. A GET to
/// `/ui/workflows/{exec_id}?jump_event=-9223372036854775808` reached
/// this exact call in `workflow_detail_ui`, with no other validation
/// in front of it. `saturating_sub` degrades it like any other
/// very-negative value instead: page 0, no error.
#[test]
fn resolve_workflow_detail_event_page_does_not_overflow_on_i64_min_jump_event() {
    let (page, page_error, jump_error) =
        resolve_workflow_detail_event_page(None, Some("-9223372036854775808"), 100);
    assert_eq!(page, 0);
    assert_eq!(page_error, None);
    assert_eq!(jump_error, None);
}

/// GREEN: a valid bound parses, and the raw display echoes the
/// caller-supplied text (not a re-formatted RFC 3339 string) with no error.
#[test]
fn parse_started_bound_accepts_valid_rfc3339() {
    let (parsed, raw, error) = parse_started_bound(Some("2026-01-01T00:00:00Z"), "started_after");
    assert_eq!(raw, "2026-01-01T00:00:00Z");
    assert!(error.is_none());
    assert_eq!(
        parsed.map(autumn_harvest::time::rfc3339),
        Some("2026-01-01T00:00:00+00:00".to_string())
    );
}

/// GREEN: a malformed bound no longer aborts the caller. It degrades
/// to "filter not applied" (`parsed` is `None`). It echoes the operator's
/// exact raw input and a recovery message. The caller can then redisplay
/// the field inline instead of discarding the page.
/// Before this change, `list_workflows_ui` `?`-propagated a bare
/// `AutumnError` here. That aborted the whole `/workflows` response
/// before the filter form (or any other filter the operator had typed)
/// was ever rendered. See the RED baseline in
/// `tests/ui_integration.rs::ui_workflows_invalid_started_after_*`.
#[test]
fn parse_started_bound_rejects_invalid_value_without_erroring() {
    let (parsed, raw, error) = parse_started_bound(Some("yesterday"), "started_after");
    assert_eq!(
        parsed, None,
        "an invalid bound must not be applied to the query"
    );
    assert_eq!(
        raw, "yesterday",
        "the operator's exact raw input is echoed back"
    );
    let error = error.expect("an invalid bound must carry a redisplayable error");
    assert!(
        error.contains("started_after") && error.contains("RFC 3339"),
        "error names the field and the expected format: {error}"
    );
}

#[test]
fn parse_started_bound_blank_or_missing_is_not_an_error() {
    assert_eq!(
        parse_started_bound(None, "started_after"),
        (None, String::new(), None)
    );
    assert_eq!(
        parse_started_bound(Some("   "), "started_after"),
        (None, String::new(), None)
    );
}

/// PR #1540: on a successful parse, `raw` must be empty, not an echo
/// of the input. `render_filters`/`build_query_string`
/// treat a non-empty raw as "still invalid, keep displaying the bad
/// text". Echoing valid text there is harmless when it already matches
/// the resolved value. See the clamping test below for where it is not.
#[test]
fn parse_page_query_field_accepts_valid_values() {
    assert_eq!(parse_page_query_field(Some("3")), (3, String::new(), None));
    assert_eq!(
        parse_page_query_field(Some("  7  ")),
        (7, String::new(), None)
    );
}

/// PR #1540: a negative page number parses. It is a well-formed
/// whole number, and is clamped, matching the pre-fix
/// `.unwrap_or(0).max(0)` behavior. `raw` must stay empty, though, so a
/// caller displays the clamped `0`, not the pre-clamp `"-5"` alongside
/// it.
#[test]
fn parse_page_query_field_clamps_negative_values_to_zero() {
    assert_eq!(parse_page_query_field(Some("-5")), (0, String::new(), None));
}

/// GREEN -- the fix under test: a non-numeric `page` no longer aborts
/// the whole `/workflows` response. It degrades to page 0 while naming
/// the bad value, so every other filter the operator entered survives.
#[test]
fn parse_page_query_field_rejects_non_numeric_text_without_erroring() {
    let (page, raw, error) = parse_page_query_field(Some("not-a-number"));
    assert_eq!(page, 0, "an invalid page falls back to page 0");
    assert_eq!(raw, "not-a-number", "the raw text is echoed back");
    let message = error.expect("an invalid page must carry a redisplayable error");
    assert!(
        message.contains("not-a-number") && message.contains("page"),
        "the error names the bad value and the field: {message}"
    );
}

#[test]
fn parse_page_query_field_blank_or_missing_is_not_an_error() {
    assert_eq!(parse_page_query_field(None), (0, String::new(), None));
    assert_eq!(
        parse_page_query_field(Some("   ")),
        (0, String::new(), None)
    );
}

#[test]
fn parse_limit_query_field_accepts_valid_values() {
    assert_eq!(
        parse_limit_query_field(Some("50"), DEFAULT_PAGE_SIZE),
        (50, String::new(), None)
    );
}

/// PR #1540: a well-formed but out-of-range limit (`0`, `100000`) is clamped, matching the pre-fix `.clamp(1,
/// MAX_PAGE_SIZE)` behavior. `raw` must stay empty here. Before this
/// fix, `render_filters` preferred a non-empty `raw` over the resolved
/// `limit`. The "Per page" field then displayed the pre-clamp text
/// (`"100000"`). Pagination used the clamped value (`200`): a
/// silent mismatch with no error explaining it.
#[test]
fn parse_limit_query_field_clamps_out_of_range_values() {
    assert_eq!(
        parse_limit_query_field(Some("0"), DEFAULT_PAGE_SIZE),
        (1, String::new(), None)
    );
    assert_eq!(
        parse_limit_query_field(Some("100000"), DEFAULT_PAGE_SIZE),
        (MAX_PAGE_SIZE, String::new(), None)
    );
}

/// GREEN -- the fix under test: a non-numeric `limit` no longer aborts
/// the whole `/workflows` response. It degrades to `DEFAULT_PAGE_SIZE`
/// while naming the bad value, matching `parse_page_query_field`.
#[test]
fn parse_limit_query_field_rejects_non_numeric_text_without_erroring() {
    let (limit, raw, error) = parse_limit_query_field(Some("a-lot"), DEFAULT_PAGE_SIZE);
    assert_eq!(
        limit, DEFAULT_PAGE_SIZE,
        "an invalid limit falls back to the default page size"
    );
    assert_eq!(raw, "a-lot", "the raw text is echoed back");
    let message = error.expect("an invalid limit must carry a redisplayable error");
    assert!(
        message.contains("a-lot") && message.contains("limit"),
        "the error names the bad value and the field: {message}"
    );
}

/// The DLQ page's default page size (50) differs from the
/// Workflows/Workers pages' (25). `parse_limit_query_field`'s `default`
/// parameter must fall back to the caller's own default on a parse
/// failure, not silently substitute `DEFAULT_PAGE_SIZE`.
#[test]
fn parse_limit_query_field_uses_the_callers_default_not_a_hardcoded_one() {
    assert_eq!(
        parse_limit_query_field(None, DEFAULT_DLQ_PAGE_SIZE),
        (DEFAULT_DLQ_PAGE_SIZE, String::new(), None)
    );
    let (limit, raw, error) = parse_limit_query_field(Some("a-lot"), DEFAULT_DLQ_PAGE_SIZE);
    assert_eq!(
        limit, DEFAULT_DLQ_PAGE_SIZE,
        "an invalid limit falls back to the DLQ page's own default, not 25"
    );
    assert_eq!(raw, "a-lot");
    assert!(
        error.is_some_and(|message| message.contains(&DEFAULT_DLQ_PAGE_SIZE.to_string())),
        "the error should name the DLQ page's own default"
    );
}

#[test]
fn parse_dag_node_query_field_accepts_valid_values() {
    assert_eq!(parse_dag_node_query_field(Some("3")), (Some(3), None));
    assert_eq!(parse_dag_node_query_field(Some("  7  ")), (Some(7), None));
}

#[test]
fn parse_dag_node_query_field_blank_or_missing_is_not_an_error() {
    assert_eq!(parse_dag_node_query_field(None), (None, None));
    assert_eq!(parse_dag_node_query_field(Some("   ")), (None, None));
}

/// GREEN -- the fix under test: a non-numeric `node` no longer aborts
/// the whole `/dags/{name}` response with axum's bare 400. It degrades
/// to no node selected while naming the bad value, matching
/// `parse_page_query_field`.
#[test]
fn parse_dag_node_query_field_rejects_non_numeric_text_without_erroring() {
    let (node, error) = parse_dag_node_query_field(Some("not-a-number"));
    assert_eq!(node, None, "an invalid node falls back to no selection");
    let message = error.expect("an invalid node must carry a redisplayable error");
    assert!(
        message.contains("not-a-number") && message.contains("node"),
        "the error names the bad value and the field: {message}"
    );
}

/// A well-formed but out-of-range node index is left as-is, not
/// rejected. `render_dag_run_graph_section` already looks it up with
/// `nodes.get(idx)` and renders no panel on a miss.
#[test]
fn parse_dag_node_query_field_leaves_out_of_range_values_for_the_caller() {
    assert_eq!(parse_dag_node_query_field(Some("9999")), (Some(9999), None));
}

#[test]
fn parse_refresh_query_field_accepts_valid_values() {
    assert_eq!(parse_refresh_query_field(Some("30")), (Some(30), None));
}

#[test]
fn parse_refresh_query_field_blank_or_missing_is_not_an_error() {
    assert_eq!(parse_refresh_query_field(None), (None, None));
    assert_eq!(parse_refresh_query_field(Some("   ")), (None, None));
}

/// GREEN -- the fix under test: a non-numeric `refresh` no longer
/// aborts the whole `/dags/{name}` response with axum's bare 400. It
/// degrades to auto-refresh disabled while naming the bad value.
#[test]
fn parse_refresh_query_field_rejects_non_numeric_text_without_erroring() {
    let (refresh, error) = parse_refresh_query_field(Some("not-a-number"));
    assert_eq!(refresh, None, "an invalid refresh disables auto-refresh");
    let message = error.expect("an invalid refresh must carry a redisplayable error");
    assert!(
        message.contains("not-a-number") && message.contains("refresh"),
        "the error names the bad value and the field: {message}"
    );
}

// ── issue #1627: Workflow Detail page 400-aborts on a non-numeric
// `event_page`/`jump_event` ──

#[test]
fn parse_jump_event_query_field_accepts_valid_values() {
    assert_eq!(parse_jump_event_query_field(Some("12")), (Some(12), None));
    assert_eq!(parse_jump_event_query_field(Some("  7  ")), (Some(7), None));
}

#[test]
fn parse_jump_event_query_field_blank_or_missing_is_not_an_error() {
    assert_eq!(parse_jump_event_query_field(None), (None, None));
    assert_eq!(parse_jump_event_query_field(Some("   ")), (None, None));
}

/// GREEN -- the fix under test: a non-numeric `jump_event` no longer
/// aborts the whole `/workflows/{id}` response with axum's bare 400
/// (issue #1627). It degrades to no jump -- `event_page` applies
/// instead -- while naming the bad value, matching
/// `parse_dag_node_query_field`.
#[test]
fn parse_jump_event_query_field_rejects_non_numeric_text_without_erroring() {
    let (jump_event, error) = parse_jump_event_query_field(Some("not-a-number"));
    assert_eq!(
        jump_event, None,
        "an invalid jump_event falls back to no jump"
    );
    let message = error.expect("an invalid jump_event must carry a redisplayable error");
    assert!(
        message.contains("not-a-number") && message.contains("jump_event"),
        "the error names the bad value and the field: {message}"
    );
}

/// A negative `jump_event` parses -- it is a well-formed whole number --
/// and is clamped to page 0 downstream, not rejected. Matches
/// `parse_page_query_field_clamps_negative_values_to_zero`.
#[test]
fn parse_jump_event_query_field_accepts_negative_values() {
    assert_eq!(parse_jump_event_query_field(Some("-5")), (Some(-5), None));
}

/// `jump_event` wins over `event_page` when both are present and valid.
#[test]
fn resolve_workflow_detail_event_page_prefers_a_valid_jump_event() {
    let (page, page_error, jump_error) =
        resolve_workflow_detail_event_page(Some("5"), Some("101"), 100);
    assert_eq!(page, 1, "event 101 (1-based) falls on page index 1");
    assert_eq!(page_error, None);
    assert_eq!(jump_error, None);
}

/// PR #1652: a valid `jump_event` must suppress a bad
/// `event_page`'s error. `event_page` plays no part in the shown page
/// once `jump_event` wins, so naming its fallback ("Showing page 1")
/// would contradict the page actually on screen.
#[test]
fn resolve_workflow_detail_event_page_suppresses_a_moot_event_page_error() {
    let (page, page_error, jump_error) =
        resolve_workflow_detail_event_page(Some("not-a-number"), Some("501"), 100);
    assert_eq!(page, 5, "the valid jump_event alone decides the page");
    assert_eq!(
        page_error, None,
        "a bad event_page must not report once jump_event overrides it"
    );
    assert_eq!(jump_error, None);
}

/// GREEN -- the fix under test: a non-numeric `event_page` no longer
/// aborts the page. It degrades to page 0 and reports the bad value,
/// exactly like the four already-fixed sibling list pages.
#[test]
fn resolve_workflow_detail_event_page_rejects_non_numeric_event_page_without_erroring() {
    let (page, page_error, jump_error) =
        resolve_workflow_detail_event_page(Some("not-a-number"), None, 100);
    assert_eq!(page, 0);
    assert!(page_error.is_some_and(|e| e.contains("not-a-number")));
    assert_eq!(jump_error, None);
}

/// GREEN -- the fix under test: a non-numeric `jump_event` no longer
/// aborts the page. It degrades to `event_page`'s own value (or 0)
/// instead, and reports the bad `jump_event` value.
#[test]
fn resolve_workflow_detail_event_page_rejects_non_numeric_jump_event_without_erroring() {
    let (page, page_error, jump_error) =
        resolve_workflow_detail_event_page(Some("2"), Some("not-a-number"), 100);
    assert_eq!(page, 2, "falls back to the valid event_page");
    assert_eq!(page_error, None);
    assert!(jump_error.is_some_and(|e| e.contains("not-a-number")));
}

/// A bad `event_page` and a bad `jump_event` at the same time must both
/// report, not hide one another. The page still degrades to 0.
#[test]
fn resolve_workflow_detail_event_page_reports_both_errors_when_both_are_invalid() {
    let (page, page_error, jump_error) =
        resolve_workflow_detail_event_page(Some("nope"), Some("also-nope"), 100);
    assert_eq!(page, 0);
    assert!(page_error.is_some_and(|e| e.contains("nope")));
    assert!(jump_error.is_some_and(|e| e.contains("also-nope")));
}

/// A negative `jump_event` degrades to page 0 with no error -- the same
/// pre-fix behavior `.max(0)` already gave a negative computed index.
#[test]
fn resolve_workflow_detail_event_page_clamps_a_negative_jump_event_to_zero() {
    let (page, page_error, jump_error) = resolve_workflow_detail_event_page(None, Some("-5"), 100);
    assert_eq!(page, 0);
    assert_eq!(page_error, None);
    assert_eq!(jump_error, None);
}

/// `jump_event=0` is out of the documented 1-based range. It is left as
/// a lenient alias for the first page, not rejected. This matches the
/// pre-fix `(0 - 1).max(0)` arithmetic exactly.
#[test]
fn resolve_workflow_detail_event_page_treats_jump_event_zero_as_page_zero() {
    let (page, page_error, jump_error) = resolve_workflow_detail_event_page(None, Some("0"), 100);
    assert_eq!(page, 0);
    assert_eq!(page_error, None);
    assert_eq!(jump_error, None);
}

#[test]
fn parse_schedule_preview_count_query_field_accepts_valid_values() {
    assert_eq!(
        parse_schedule_preview_count_query_field(Some("25")),
        (25, None)
    );
}

#[test]
fn parse_schedule_preview_count_query_field_blank_or_missing_is_not_an_error() {
    assert_eq!(
        parse_schedule_preview_count_query_field(None),
        (SCHEDULE_PREVIEW_DEFAULT_COUNT, None)
    );
    assert_eq!(
        parse_schedule_preview_count_query_field(Some("   ")),
        (SCHEDULE_PREVIEW_DEFAULT_COUNT, None)
    );
}

/// A well-formed but out-of-range count is clamped, matching the
/// pre-fix `.clamp(1, 100)` behavior.
#[test]
fn parse_schedule_preview_count_query_field_clamps_out_of_range_values() {
    assert_eq!(
        parse_schedule_preview_count_query_field(Some("0")),
        (1, None)
    );
    assert_eq!(
        parse_schedule_preview_count_query_field(Some("1000")),
        (100, None)
    );
}

/// GREEN -- the fix under test: `count` was typed `Option<usize>`
/// directly on `SchedulePreviewUiParams`. A non-numeric value then
/// failed axum's own query deserialization with a bare 400. That
/// happened before `schedule_preview_ui` ever ran, aborting the whole
/// preview page. It now degrades to `SCHEDULE_PREVIEW_DEFAULT_COUNT`
/// while naming the bad value, matching `parse_dag_node_query_field`.
#[test]
fn parse_schedule_preview_count_query_field_rejects_non_numeric_text_without_erroring() {
    let (count, error) = parse_schedule_preview_count_query_field(Some("not-a-number"));
    assert_eq!(
        count, SCHEDULE_PREVIEW_DEFAULT_COUNT,
        "an invalid count falls back to the page's default"
    );
    let message = error.expect("an invalid count must carry a redisplayable error");
    assert!(
        message.contains("not-a-number") && message.contains("count"),
        "the error names the bad value and the field: {message}"
    );
}

#[test]
fn parse_schedule_runs_limit_query_field_accepts_valid_values() {
    assert_eq!(
        parse_schedule_runs_limit_query_field(Some("50")),
        (Some(50), String::new(), None)
    );
}

#[test]
fn parse_schedule_runs_limit_query_field_blank_or_missing_is_not_an_error() {
    assert_eq!(
        parse_schedule_runs_limit_query_field(None),
        (None, String::new(), None)
    );
    assert_eq!(
        parse_schedule_runs_limit_query_field(Some("   ")),
        (None, String::new(), None)
    );
}

/// PR #1641: a well-formed but out-of-range limit (`0`, `100000`)
/// is clamped here, not left for
/// `ScheduleRunsParams::from_query_pairs` to reject. The "Rows" field
/// is a text control with no browser-side floor. An unclamped `0`
/// would reach `from_query_pairs` and abort the whole page. That is the
/// exact defect class this PR exists to close.
#[test]
fn parse_schedule_runs_limit_query_field_clamps_out_of_range_values() {
    assert_eq!(
        parse_schedule_runs_limit_query_field(Some("0")),
        (Some(1), String::new(), None)
    );
    assert_eq!(
        parse_schedule_runs_limit_query_field(Some("100000")),
        (Some(crate::schedule_runs::MAX_LIMIT), String::new(), None)
    );
}

/// GREEN -- the fix under test: `limit` was typed `Option<i64>` directly
/// on `ScheduleRunsUiParams`. A non-numeric value then failed axum's
/// own query deserialization with a bare 400. That happened before
/// `schedule_runs_ui` ever ran, discarding the `origin`/`state`
/// filters already on the URL along with the rest of the page. It now
/// degrades to no limit (the endpoint's own default) while naming the
/// bad value. It also echoes the raw text back for redisplay, matching
/// `parse_limit_query_field`.
#[test]
fn parse_schedule_runs_limit_query_field_rejects_non_numeric_text_without_erroring() {
    let (limit, raw, error) = parse_schedule_runs_limit_query_field(Some("not-a-number"));
    assert_eq!(limit, None, "an invalid limit falls back to no override");
    assert_eq!(raw, "not-a-number", "the raw text is echoed for redisplay");
    let message = error.expect("an invalid limit must carry a redisplayable error");
    assert!(
        message.contains("not-a-number") && message.contains("limit"),
        "the error names the bad value and the field: {message}"
    );
}

/// PR #1641: the Next link used to be built from `limit` alone. A parse failure leaves `limit` at `None`. The
/// operator's bad text, and the error naming it, then silently
/// vanished on the very click meant to preserve their place.
#[test]
fn schedule_runs_view_query_suffix_carries_the_invalid_raw_limit() {
    let view = ScheduleRunsView {
        limit: None,
        limit_raw: "not-a-number".to_string(),
        origin: Some("scheduled".to_string()),
        state: None,
    };
    assert_eq!(view.query_suffix(), "&limit=not-a-number&origin=scheduled");
}

/// A clean, already-resolved `limit` still round-trips as before.
#[test]
fn schedule_runs_view_query_suffix_carries_the_resolved_limit_when_valid() {
    let view = ScheduleRunsView {
        limit: Some(5),
        limit_raw: String::new(),
        origin: None,
        state: None,
    };
    assert_eq!(view.query_suffix(), "&limit=5");
}

/// PR #1540: a `type="number"` input sanitizes an invalid value to blank at render time in a real browser. The
/// operator could then never see or edit the exact text they typed.
/// That holds even though the HTML source already carried it, and
/// thus this test, if it only checked `contains("not-a-number")`. The
/// "Per page" field must be a text control, matching the Workers page's
/// `shard` filter.
#[test]
fn per_page_input_is_a_text_control_that_can_hold_invalid_text() {
    let markup = render_filters(
        None,
        None,
        None,
        "",
        None,
        "",
        None,
        None,
        DEFAULT_PAGE_SIZE,
        "not-a-number",
        Some("invalid limit 'not-a-number'"),
        &ListFilterField::default(),
    )
    .into_string();
    assert!(
        markup.contains(r#"input type="text" inputmode="numeric" pattern="[0-9]*" name="limit""#),
        "the Per page field must be a text control, not type=\"number\": {markup}"
    );
    assert!(
        markup.contains("value=\"not-a-number\""),
        "the operator's invalid input must be preserved: {markup}"
    );
}

#[test]
fn parse_limit_query_field_blank_or_missing_is_not_an_error() {
    assert_eq!(
        parse_limit_query_field(None, DEFAULT_PAGE_SIZE),
        (DEFAULT_PAGE_SIZE, String::new(), None)
    );
    assert_eq!(
        parse_limit_query_field(Some("   "), DEFAULT_PAGE_SIZE),
        (DEFAULT_PAGE_SIZE, String::new(), None)
    );
}

/// Issue #619: with nothing paused **and** every shard readable, the banner
/// renders nothing. A healthy Workers page is then byte-identical to
/// before the feature.
#[test]
fn paused_queues_banner_is_empty_when_nothing_is_paused() {
    assert_eq!(render_paused_queues_banner(&[], &[]).into_string(), "");
}

/// A pool that is never connected to; `.build()` is lazy, so constructing it
/// performs no I/O and `acquire_conn` on it fails fast.
fn never_connecting_pool() -> autumn_harvest::worker::DbPool {
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new("postgres://harvest:harvest@127.0.0.1:1/never");
    deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("lazy pool builds without connecting")
}

/// Issue #619: mid a shard-add rollout the router
/// advertises a shard this process has no pool for. Fanning out over the
/// pools alone would give that shard no future, so it could never
/// reach `unreadable_shards`. If it is the only shard holding a queue,
/// the Workers page then renders no pause warning at all. That is the
/// invisible-hold bug the warning exists to prevent.
///
/// This guards the *reporting* half (a `None` pool is reported, never
/// dropped). Its counterpart is that a router-known poolless shard resolves
/// to `None`, not a default-fallback pool. The API side guards that in
/// `resolve_expected_shard_pools_flags_poolless_shard_not_default_fallback`.
#[tokio::test]
async fn scan_reports_an_expected_shard_that_has_no_local_pool() {
    let live = never_connecting_pool();
    // Shard 0 has a pool (whose read will fail); shard 1 is the poolless,
    // router-known shard. Both must be reported.
    let scan = scan_paused_queues(vec![(0, Some(&live)), (1, None)], &[0, 1]).await;
    assert!(
        scan.unreadable_shards.contains(&1),
        "a poolless expected shard must be reported unreadable, not dropped: {:?}",
        scan.unreadable_shards
    );
    assert_eq!(
        scan.unreadable_shards,
        vec![0, 1],
        "both an unreadable pool and a missing pool are reported, sorted"
    );
    assert!(
        scan.rows.is_empty(),
        "no shard was read, so there are no rows to show"
    );
    // And the banner is therefore non-empty: silence here is the lie.
    assert!(
        !render_paused_queues_banner(&scan.rows, &scan.unreadable_shards)
            .into_string()
            .is_empty(),
        "an unread/poolless shard must never render as a clean page"
    );
}

/// The poolless shard is reported even when it is the ONLY expected shard.
/// The fold does not depend on some other shard producing a future.
#[tokio::test]
async fn scan_reports_a_lone_poolless_shard() {
    let scan = scan_paused_queues(vec![(7, None)], &[7]).await;
    assert_eq!(scan.unreadable_shards, vec![7]);
}

/// Issue #619: a shard whose pause state could not be read makes the
/// banner's silence a lie. A hold that exists ONLY on that shard is absent
/// from `rows` entirely. The warning must therefore render even with zero
/// rows, because that is exactly the case an operator misreads as "dispatch
/// is flowing, look elsewhere".
#[test]
fn unreadable_shard_warns_even_with_no_visible_holds() {
    let html = render_paused_queues_banner(&[], &[1, 3]).into_string();
    assert!(
        !html.is_empty(),
        "an unread shard must never render as a clean page"
    );
    assert!(
        html.contains("Queue pause state incomplete"),
        "must name the condition: {html}"
    );
    assert!(html.contains("1, 3"), "must name the failed shards: {html}");
    assert!(
        html.contains("MISSING"),
        "must say a hold could be missing entirely: {html}"
    );
    assert!(
        html.contains("/admin/queues/paused"),
        "must point at the authoritative per-shard read: {html}"
    );
    // No hold is visible, so there is nothing to tabulate.
    assert!(
        !html.contains("Queue dispatch paused") && !html.contains("<table"),
        "with zero rows there must be no hold banner or table: {html}"
    );
}

/// The two warnings are independent: a visible hold PLUS an unread shard must
/// show both, because the shown `Scope` can understate the real coverage.
#[test]
fn unreadable_shard_warning_composes_with_a_visible_hold() {
    let rows = vec![PausedQueueBannerRow {
        queue_name: "email-workers".to_string(),
        reason: "SMTP provider outage".to_string(),
        paused_by: "alice".to_string(),
        paused_at: jiff::Timestamp::now(),
        scope_shard_id: None,
        held_task_count: 7,
        provenance_uniform: true,
        coverage: autumn_harvest::queue_pause::PauseCoverage::PartialFleet,
    }];
    let html = render_paused_queues_banner(&rows, &[2]).into_string();
    assert!(
        html.contains("Queue pause state incomplete"),
        "read-failure warning: {html}"
    );
    assert!(
        html.contains("Queue dispatch paused"),
        "hold banner still rendered: {html}"
    );
    assert!(
        html.contains("email-workers"),
        "table still rendered: {html}"
    );
    // The incomplete-read warning must come FIRST: "we do not know" outranks
    // the partial-coverage detail it may itself explain.
    let read_at = html.find("Queue pause state incomplete").unwrap();
    let hold_at = html.find("Queue dispatch paused").unwrap();
    assert!(
        read_at < hold_at,
        "the unknown-state warning must precede the hold banner: {html}"
    );
}

/// AC6: the banner shows the queue name, held count, actor and reason.
/// An operator sees WHO paused WHAT and WHY without leaving the page.
#[test]
fn paused_queues_banner_surfaces_reason_actor_and_held_count() {
    let rows = vec![PausedQueueBannerRow {
        queue_name: "email-workers".to_string(),
        reason: "SMTP provider outage".to_string(),
        paused_by: "alice".to_string(),
        paused_at: jiff::Timestamp::now(),
        scope_shard_id: None,
        held_task_count: 42,
        provenance_uniform: true,
        coverage: autumn_harvest::queue_pause::PauseCoverage::Fleet,
    }];
    let html = render_paused_queues_banner(&rows, &[]).into_string();
    assert!(html.contains("email-workers"), "queue name: {html}");
    assert!(html.contains("SMTP provider outage"), "reason: {html}");
    assert!(html.contains("alice"), "actor: {html}");
    assert!(html.contains("42"), "held count: {html}");
    assert!(html.contains("fleet-wide"), "scope: {html}");
    assert!(
        !html.contains("mixed across shards"),
        "a uniform hold must NOT be marked mixed: {html}"
    );
}

/// AC7: pause is fleet-wide by default, so the same queue paused on two
/// shards is ONE banner row whose held count is the fleet-wide sum.
#[test]
fn paused_queue_rows_merge_across_shards_summing_held_counts() {
    let earlier = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(600);
    let later = jiff::Timestamp::now();
    let merged = merge_paused_queue_banner_rows(
        vec![
            (
                1,
                autumn_harvest::queue_pause::PausedQueue {
                    queue_name: "email-workers".to_string(),
                    reason: "later shard".to_string(),
                    paused_by: "bob".to_string(),
                    paused_at: later,
                    scope_shard_id: Some(1),
                    held_task_count: 3,
                },
            ),
            (
                0,
                autumn_harvest::queue_pause::PausedQueue {
                    queue_name: "email-workers".to_string(),
                    reason: "earliest pause wins".to_string(),
                    paused_by: "alice".to_string(),
                    paused_at: earlier,
                    scope_shard_id: Some(0),
                    held_task_count: 4,
                },
            ),
        ],
        &[0, 1],
    );
    assert_eq!(merged.len(), 1, "one row per queue name");
    assert_eq!(
        merged[0].held_task_count, 7,
        "held counts sum across shards"
    );
    assert_eq!(
        merged[0].paused_at, earlier,
        "the earliest pause instant is the one an operator reasons about"
    );
    assert_eq!(
        merged[0].reason, "earliest pause wins",
        "provenance travels with the earliest pause, not a mix"
    );
    assert_eq!(merged[0].paused_by, "alice");
}

/// Issue #619: two shards can hold the same queue with *different*
/// reasons/actors (`shard_id` scoping, plus the idempotent re-pause that
/// preserves the original provenance). The banner sums both shards' held
/// tasks. Labelling that total with one shard's story would tell the
/// operator something untrue about the rest of the fleet. It must be
/// flagged instead.
#[test]
fn divergent_shard_provenance_is_flagged_and_visibly_marked() {
    let earlier = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(600);
    let later = jiff::Timestamp::now();
    let merged = merge_paused_queue_banner_rows(
        vec![
            (
                0,
                autumn_harvest::queue_pause::PausedQueue {
                    queue_name: "payments".to_string(),
                    reason: "shard-0 provider degraded".to_string(),
                    paused_by: "alice".to_string(),
                    paused_at: earlier,
                    scope_shard_id: Some(0),
                    held_task_count: 4,
                },
            ),
            (
                1,
                autumn_harvest::queue_pause::PausedQueue {
                    queue_name: "payments".to_string(),
                    reason: "shard-1 unrelated incident".to_string(),
                    paused_by: "bob".to_string(),
                    paused_at: later,
                    scope_shard_id: Some(1),
                    held_task_count: 9,
                },
            ),
        ],
        &[0, 1],
    );
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].held_task_count, 13, "the total is fleet-wide");
    assert!(
        !merged[0].provenance_uniform,
        "the shards disagree on reason, actor AND scope"
    );

    let html = render_paused_queues_banner(&merged, &[]).into_string();
    assert!(
        html.contains("mixed across shards"),
        "divergent provenance must be visible, not silently attributed to \
         one shard: {html}"
    );
    assert!(
        html.contains("mixed provenance across shards"),
        "the banner summary must count the divergent queue(s): {html}"
    );
}

/// The uniformity rule must match `api::merge_paused_queue_rows` exactly.
/// It compares `(reason, paused_by, scope_shard_id)` and NOT `paused_at`.
/// Each shard stamps its own `NOW()`, so a fleet-wide hold whose shards
/// agree on the story must never be flagged as mixed.
#[test]
fn differing_paused_at_alone_does_not_flag_divergence() {
    let merged = merge_paused_queue_banner_rows(
        vec![
            (
                0,
                autumn_harvest::queue_pause::PausedQueue {
                    queue_name: "payments".to_string(),
                    reason: "provider outage".to_string(),
                    paused_by: "alice".to_string(),
                    paused_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(3),
                    scope_shard_id: None,
                    held_task_count: 2,
                },
            ),
            (
                1,
                autumn_harvest::queue_pause::PausedQueue {
                    queue_name: "payments".to_string(),
                    reason: "provider outage".to_string(),
                    paused_by: "alice".to_string(),
                    paused_at: jiff::Timestamp::now(),
                    scope_shard_id: None,
                    held_task_count: 5,
                },
            ),
        ],
        &[0, 1],
    );
    assert!(
        merged[0].provenance_uniform,
        "a fleet-wide hold's per-shard NOW() skew is not a divergence"
    );
    let html = render_paused_queues_banner(&merged, &[]).into_string();
    assert!(!html.contains("mixed across shards"), "{html}");
}

/// Issue #619: a fleet-wide pause that only reached SOME shards must
/// not read as "fleet-wide".
///
/// The shards it reached persist `scope_shard_id = NULL`. The ones it
/// missed persist **no row at all**. So the stored intent looks like a
/// complete hold, while the missed shards keep dispatching into the
/// outage the operator is trying to hold back. Scope therefore comes
/// from real coverage against the expected shard set.
#[test]
fn a_partially_applied_fleet_pause_is_not_rendered_as_fleet_wide() {
    let row = |shard: i32| {
        (
            shard,
            autumn_harvest::queue_pause::PausedQueue {
                queue_name: "payments".to_string(),
                reason: "stripe outage".to_string(),
                paused_by: "alice".to_string(),
                paused_at: jiff::Timestamp::now(),
                // Fleet-wide INTENT -- what a fleet-wide request writes.
                scope_shard_id: None,
                held_task_count: 3,
            },
        )
    };

    // Shard 1 was missed: it has no row and is still dispatching.
    let partial = merge_paused_queue_banner_rows(vec![row(0)], &[0, 1]);
    assert_eq!(
        partial[0].coverage,
        autumn_harvest::queue_pause::PauseCoverage::PartialFleet,
        "one of two expected shards holds the queue -- intent says \
         fleet-wide, reality does not"
    );
    let html = render_paused_queues_banner(&partial, &[]).into_string();
    assert!(
        html.contains("partially applied"),
        "the Scope cell must not claim fleet-wide coverage: {html}"
    );
    assert!(
        html.contains("still dispatching"),
        "the banner summary must tell the operator to re-issue the pause: \
         {html}"
    );

    // Both shards held: the same stored intent now really is fleet-wide.
    let complete = merge_paused_queue_banner_rows(vec![row(0), row(1)], &[0, 1]);
    assert_eq!(
        complete[0].coverage,
        autumn_harvest::queue_pause::PauseCoverage::Fleet
    );
    let html = render_paused_queues_banner(&complete, &[]).into_string();
    assert!(html.contains("fleet-wide"), "{html}");
    assert!(
        !html.contains("partially applied") && !html.contains("still dispatching"),
        "a complete hold must not be marked partial: {html}"
    );
}

/// Merged rows are sorted by queue name so the banner is stable across
/// refreshes (shard iteration order must not shuffle it).
#[test]
fn paused_queue_rows_are_sorted_by_queue_name() {
    let now = jiff::Timestamp::now();
    let mk = |name: &str| autumn_harvest::queue_pause::PausedQueue {
        queue_name: name.to_string(),
        reason: "r".to_string(),
        paused_by: "a".to_string(),
        paused_at: now,
        scope_shard_id: None,
        held_task_count: 1,
    };
    let merged = merge_paused_queue_banner_rows(
        vec![(0, mk("zeta")), (0, mk("alpha")), (0, mk("mid"))],
        &[0],
    );
    let names: Vec<&str> = merged.iter().map(|r| r.queue_name.as_str()).collect();
    assert_eq!(names, vec!["alpha", "mid", "zeta"]);
}

#[test]
fn url_encode_preserves_unreserved_and_encodes_space() {
    assert_eq!(url_encode("foo-bar.BAZ_1~"), "foo-bar.BAZ_1~");
    assert_eq!(url_encode("a b"), "a%20b");
    assert_eq!(url_encode("é"), "%C3%A9");
}

#[test]
fn badge_class_buckets_known_and_unknown_states() {
    assert_eq!(badge_class("RUNNING"), "RUNNING");
    assert_eq!(badge_class("COMPLETED"), "COMPLETED");
    assert_eq!(badge_class("FAILED"), "FAILED");
    assert_eq!(badge_class("CANCELLED"), "CANCELLED");
    assert_eq!(badge_class("TERMINATED"), "TERMINATED");
    assert_eq!(badge_class("MYSTERY"), "UNKNOWN");
}

#[test]
fn dead_letter_task_kind_label_recognizes_callback_rows() {
    // Issue #921 review: a completion-callback dead letter (issue #605)
    // used to render as "Unknown" instead of a recognized kind.
    assert_eq!(dead_letter_task_kind_label("CALLBACK"), "Callback");
    assert_eq!(dead_letter_task_kind_label("callback"), "Callback");
    assert_eq!(dead_letter_task_kind_label("ACTIVITY"), "Activity");
    assert_eq!(dead_letter_task_kind_label("WORKFLOW"), "Workflow");
    assert_eq!(dead_letter_task_kind_label("TIMER"), "Unknown");
}

#[test]
fn pause_and_resume_flashes_distinguish_noops() {
    // Issue #609: a no-op resume (the run was not paused) must not flash
    // "Workflow resumed". An idempotent repeat pause must not claim it
    // performed the transition.
    assert_eq!(resume_flash_message(true), "Workflow resumed");
    assert_eq!(
        resume_flash_message(false),
        "Workflow was not paused; nothing to resume"
    );
    assert_eq!(pause_flash_message(true), "Workflow paused");
    assert_eq!(pause_flash_message(false), "Workflow was already paused");
}

#[test]
fn event_label_disambiguates_terminate_from_cancel() {
    // The WorkflowCancelled event is reused for force-terminate (#504). The
    // timeline label follows the authoritative execution state, so a
    // terminated run reads "Workflow terminated", matching its badge.
    let data = serde_json::json!({});
    assert_eq!(
        event_human_label("WorkflowCancelled", &data, "TERMINATED"),
        "Workflow terminated"
    );
    assert_eq!(
        event_human_label("WorkflowCancelled", &data, "CANCELLED"),
        "Workflow cancelled"
    );
}

#[test]
fn event_label_shows_build_and_worker_per_decision() {
    let data = serde_json::json!({
        "type": "DecisionCommitted",
        "data": {"build_id": "build-7", "worker_id": "worker-eu-1"},
    });
    assert_eq!(
        event_human_label("DecisionCommitted", &data, "RUNNING"),
        "Decision committed: build build-7, worker worker-eu-1"
    );
    let legacy = serde_json::json!({
        "type": "DecisionCommitted",
        "data": {"build_id": "", "worker_id": "w"},
    });
    assert_eq!(
        event_human_label("DecisionCommitted", &legacy, "RUNNING"),
        "Decision committed: build <none>, worker w"
    );
}

#[test]
fn layout_escapes_title_but_keeps_body_markup() {
    let body = html! { p { "hello" } };
    let html = layout("<evil>", &body, "", None).into_string();
    assert!(html.contains("<title>&lt;evil&gt;</title>"));
    assert!(html.contains("<p>hello</p>"));
    assert!(html.contains("🔭 Vantage"));
}

#[test]
fn build_query_string_omits_default_limit() {
    assert_eq!(
        build_query_string(DEFAULT_PAGE_SIZE, "", None, None, None, "", "", None),
        ""
    );
    assert_eq!(
        build_query_string(10, "", None, None, None, "", "", None),
        "&limit=10"
    );
    assert_eq!(
        build_query_string(
            DEFAULT_PAGE_SIZE,
            "",
            Some("FAILED"),
            None,
            None,
            "",
            "",
            None
        ),
        "&state=FAILED"
    );
    assert_eq!(
        build_query_string(50, "", Some("with space"), None, None, "", "", None),
        "&limit=50&state=with%20space"
    );
}

#[test]
fn build_query_string_includes_workflow_name_and_search_attrs() {
    assert_eq!(
        build_query_string(
            DEFAULT_PAGE_SIZE,
            "",
            None,
            Some("onboarding"),
            None,
            "",
            "",
            None
        ),
        "&workflow_name=onboarding"
    );
    let pair = ("tenant".to_string(), "acme".to_string());
    assert_eq!(
        build_query_string(DEFAULT_PAGE_SIZE, "", None, None, Some(&pair), "", "", None),
        "&search_attr_key=tenant&search_attr_value=acme"
    );
}

/// PR #1333: a Next/Previous link must not silently drop an invalid
/// `started_after`/`started_before` that an operator is still correcting.
/// That would clear the value and its inline error (see
/// `parse_started_bound`). The click looks unrelated to the filter form,
/// and comes one page after the operator typed the value.
#[test]
fn build_query_string_preserves_invalid_date_text_for_pagination() {
    assert_eq!(
        build_query_string(
            DEFAULT_PAGE_SIZE,
            "",
            None,
            None,
            None,
            "yesterday",
            "",
            None
        ),
        "&started_after=yesterday"
    );
    assert_eq!(
        build_query_string(
            DEFAULT_PAGE_SIZE,
            "",
            None,
            None,
            None,
            "",
            "not-a-date",
            None
        ),
        "&started_before=not-a-date"
    );
}

/// PR #1540, the `limit` field. `limit_raw` is non-empty only
/// on a genuine parse failure (`parse_limit_query_field`). It must
/// override the resolved `limit` in the link, rather than being
/// dropped alongside it.
#[test]
fn build_query_string_preserves_invalid_limit_text_for_pagination() {
    assert_eq!(
        build_query_string(
            DEFAULT_PAGE_SIZE,
            "not-a-number",
            None,
            None,
            None,
            "",
            "",
            None
        ),
        "&limit=not-a-number"
    );
}

/// `started_after_raw`/`started_before_raw` is the operator's exact typed
/// text on success too. `parse_started_bound` returns `trimmed`, not a
/// reformatted `DateTime`. So a link keeps e.g. the `Z` suffix as typed
/// rather than normalizing it to `+00:00`.
#[test]
fn build_query_string_includes_valid_started_after_before() {
    assert_eq!(
        build_query_string(
            DEFAULT_PAGE_SIZE,
            "",
            None,
            None,
            None,
            "2026-01-01T00:00:00Z",
            "2026-12-31T23:59:59Z",
            None
        ),
        "&started_after=2026-01-01T00%3A00%3A00Z&started_before=2026-12-31T23%3A59%3A59Z"
    );
}

#[test]
fn dead_letter_bulk_actions_submit_explicit_limit_for_matching_rows() {
    let filters = DeadLetterUiFilters {
        workflow_name: Some("invoice_workflow".to_string()),
        ..DeadLetterUiFilters::default()
    };

    let filter_raw = DeadLetterUiFilterRaw::default();
    let html = render_dead_letter_bulk_actions(
        &filters,
        &filter_raw,
        DEFAULT_DLQ_PAGE_SIZE,
        "",
        None,
        250,
    )
    .into_string();

    assert!(html.contains("name=\"limit\" value=\"250\""));
    assert!(html.contains("Replay all matching (250)"));
    assert!(html.contains("Discard all matching (250)"));
    assert!(html.contains("Replay 250 matching dead-letter entries?"));
    assert!(html.contains("Discard 250 matching dead-letter entries?"));
}

/// PR #1420: `parse_bulk_dlq_form` (crates/autumn-harvest-plugin/
/// src/api/dlq.rs) re-validates `task_kind`/`failed_after`/`failed_before`
/// strictly and 400s on a bad value. The bulk-action forms must never
/// submit an invalid raw value as a hidden field. Otherwise
/// replay/discard aborts instead of running. That is the exact bug this
/// PR fixes, one layer down. An invalid field is "filter not applied"
/// here, so it must be omitted, not echoed with its raw, unparseable
/// text.
#[test]
fn dead_letter_bulk_actions_omit_invalid_filter_instead_of_submitting_raw_value() {
    let filters = DeadLetterUiFilters {
        workflow_name: Some("invoice_workflow".to_string()),
        ..DeadLetterUiFilters::default()
    };
    let filter_raw = DeadLetterUiFilterRaw {
        task_kind: "zombie".to_string(),
        task_kind_error: Some("bad task_kind".to_string()),
        failed_after: "not-a-date".to_string(),
        failed_after_error: Some("bad failed_after".to_string()),
        failed_before: String::new(),
        failed_before_error: None,
        shard_id: String::new(),
        shard_id_error: None,
    };
    let html =
        render_dead_letter_bulk_actions(&filters, &filter_raw, DEFAULT_DLQ_PAGE_SIZE, "", None, 5)
            .into_string();
    assert!(
        !html.contains("name=\"task_kind\""),
        "the invalid task_kind must never be submitted as a bulk-action selector: {html}"
    );
    assert!(
        !html.contains("name=\"failed_after\""),
        "the invalid failed_after must never be submitted as a bulk-action selector: {html}"
    );
    assert!(
        html.contains("value=\"invoice_workflow\""),
        "the valid workflow_name filter must still be carried: {html}"
    );
    // The raw invalid text may still appear in `return_to`. It is a
    // GET redirect target, not a bulk selector field. Carrying it there
    // is how the inline error redisplays after the action completes.
    assert!(
        html.contains("return_to") && html.contains("zombie"),
        "the raw value is expected to survive in return_to, just not as a selector field: {html}"
    );
}

#[test]
fn dead_letter_bulk_actions_label_when_limited_by_api_cap() {
    let filters = DeadLetterUiFilters {
        workflow_name: Some("invoice_workflow".to_string()),
        ..DeadLetterUiFilters::default()
    };

    let filter_raw = DeadLetterUiFilterRaw::default();
    let html = render_dead_letter_bulk_actions(
        &filters,
        &filter_raw,
        DEFAULT_DLQ_PAGE_SIZE,
        "",
        None,
        1_200,
    )
    .into_string();

    assert!(html.contains("name=\"limit\" value=\"1000\""));
    assert!(html.contains("Replay first 1000 matching (1200 total)"));
    assert!(html.contains("Discard first 1000 matching (1200 total)"));
    assert!(html.contains("Replay first 1000 of 1200 matching dead-letter entries?"));
    assert!(html.contains("Discard first 1000 of 1200 matching dead-letter entries?"));
}

#[test]
fn parse_dead_letter_task_kind_filter_accepts_known_values_case_insensitively() {
    assert_eq!(
        parse_dead_letter_task_kind_filter(Some("Activity")),
        (
            Some(DeadLetterTaskKind::Activity),
            "Activity".to_string(),
            None
        )
    );
    assert_eq!(
        parse_dead_letter_task_kind_filter(Some("workflow")),
        (
            Some(DeadLetterTaskKind::Workflow),
            "workflow".to_string(),
            None
        )
    );
}

/// GREEN — the fix under test: an unrecognized `task_kind` no longer
/// aborts `list_dead_letters_ui`. It degrades to "filter not applied"
/// (parsed is `None`) while carrying the raw text and a recovery
/// message. The page can then redisplay the form inline, instead of
/// discarding it. Same contract as `parse_worker_status_filter` on the
/// Workers page (#1378). Before this change, `parse_dead_letter_ui_filters`
/// `?`-propagated `DeadLetterTaskKind::parse`'s bare
/// `AutumnError::bad_request_msg` here. That aborted the whole
/// `/dead-letters` response before the filter form was ever rendered —
/// along with the `workflow_name`/`shard_id` filters the operator had
/// already typed.
#[test]
fn parse_dead_letter_task_kind_filter_rejects_unknown_value_without_erroring() {
    let (parsed, raw, error) = parse_dead_letter_task_kind_filter(Some("zombie"));
    assert_eq!(parsed, None, "an invalid task_kind must not be applied");
    assert_eq!(
        raw, "zombie",
        "the operator's exact raw input is echoed back"
    );
    let error = error.expect("an invalid task_kind must carry a redisplayable error");
    assert!(
        error.contains("zombie") && error.contains("Activity"),
        "error names the bad value and a valid option: {error}"
    );
}

#[test]
fn parse_dead_letter_task_kind_filter_blank_or_missing_is_not_an_error() {
    assert_eq!(
        parse_dead_letter_task_kind_filter(None),
        (None, String::new(), None)
    );
    assert_eq!(
        parse_dead_letter_task_kind_filter(Some("   ")),
        (None, String::new(), None)
    );
}

#[test]
fn parse_dead_letter_time_filter_accepts_rfc3339() {
    let (parsed, raw, error) =
        parse_dead_letter_time_filter("failed_after", Some("2026-05-10T00:00:00Z"));
    assert!(parsed.is_some());
    assert_eq!(raw, "2026-05-10T00:00:00Z");
    assert_eq!(error, None);
}

/// GREEN — the fix under test: a malformed `failed_after`/`failed_before`
/// no longer aborts the page. Before this change,
/// `parse_dead_letter_time_filter` returned `Result<_, AutumnError>`.
/// `parse_dead_letter_ui_filters` then propagated it with a bare `?`.
/// That matched the same discard-the-page-on-bad-filter pattern already
/// fixed on the Workflows page's `started_after`/`started_before` (#1333).
#[test]
fn parse_dead_letter_time_filter_rejects_malformed_value_without_erroring() {
    let (parsed, raw, error) = parse_dead_letter_time_filter("failed_after", Some("not-a-date"));
    assert_eq!(parsed, None, "an invalid timestamp must not be applied");
    assert_eq!(
        raw, "not-a-date",
        "the operator's exact raw input is echoed back"
    );
    let error = error.expect("an invalid timestamp must carry a redisplayable error");
    assert!(
        error.contains("failed_after") && error.contains("RFC 3339"),
        "error names the field and the expected format: {error}"
    );
}

#[test]
fn parse_dead_letter_time_filter_blank_or_missing_is_not_an_error() {
    assert_eq!(
        parse_dead_letter_time_filter("failed_after", None),
        (None, String::new(), None)
    );
    assert_eq!(
        parse_dead_letter_time_filter("failed_after", Some("   ")),
        (None, String::new(), None)
    );
}

/// GREEN — the fix under test. `reset_to_event_id` used to be typed
/// `i64` straight on the `Form<..>` extractor struct for the "Reset to
/// event N" action. A non-numeric value failed axum's own form
/// deserialization. That aborted the request with a bare framework 400.
/// The handler never ran. The operator's reason was never read, and no
/// flash message could render. Reset is not a filter; it is the
/// runbook's destructive recovery action for a stuck child workflow or
/// a non-determinism failure. A malformed value must be rejected with a
/// clear error. It must never be silently defaulted to some other
/// event.
#[test]
fn parse_reset_to_event_id_accepts_valid_values() {
    assert_eq!(parse_reset_to_event_id("1"), Ok(1));
    assert_eq!(parse_reset_to_event_id("  42  "), Ok(42));
    assert_eq!(parse_reset_to_event_id("0"), Ok(0));
    assert_eq!(parse_reset_to_event_id("-3"), Ok(-3));
}

#[test]
fn parse_reset_to_event_id_rejects_non_numeric_text() {
    let err = parse_reset_to_event_id("abc").expect_err("must reject non-numeric text");
    assert!(
        err.contains("abc"),
        "the error must name the bad value: {err}"
    );
}

#[test]
fn parse_reset_to_event_id_rejects_a_fraction() {
    // A `type="number"` input's `step="1"` default blocks this in a
    // real browser. A bare `Form` POST from any other client is still a
    // reachable path. It must not 400 before the handler runs.
    assert!(parse_reset_to_event_id("1.5").is_err());
}

#[test]
fn parse_reset_to_event_id_rejects_i64_overflow() {
    assert!(parse_reset_to_event_id("99999999999999999999").is_err());
}

#[test]
fn parse_reset_to_event_id_rejects_blank_or_missing() {
    let err = parse_reset_to_event_id("").expect_err("empty text must be rejected");
    assert!(err.contains("required"), "error must explain why: {err}");
    assert!(parse_reset_to_event_id("   ").is_err());
}

/// GREEN — the fix under test: `shard`/`shard_id` used to be typed
/// `Option<i32>` straight on the `Query<..>` extractor struct on all
/// three list pages. A non-numeric value failed axum's own query
/// deserialization, aborting the request with a bare framework 400.
/// That happened before any handler, filter form, or the operator's
/// other filters ever rendered. It is one layer earlier than the
/// page-abort bug the `task_kind`/`failed_after`/`failed_before`/
/// `status`/`stale` filters already fix, and with no styled error at
/// all.
#[test]
fn parse_shard_id_filter_accepts_valid_values() {
    assert_eq!(
        parse_shard_id_filter("shard_id", Some("0")),
        (Some(0), "0".to_string(), None)
    );
    assert_eq!(
        parse_shard_id_filter("shard_id", Some("  3  ")),
        (Some(3), "3".to_string(), None)
    );
    assert_eq!(
        parse_shard_id_filter("shard_id", Some("-1")),
        (Some(-1), "-1".to_string(), None)
    );
}

#[test]
fn parse_shard_id_filter_rejects_invalid_value_without_erroring() {
    let (parsed, raw, error) = parse_shard_id_filter("shard_id", Some("north"));
    assert_eq!(parsed, None, "an invalid shard_id must not be applied");
    assert_eq!(raw, "north", "the raw text must echo the operator's input");
    let message = error.expect("an invalid shard_id must carry a redisplayable error");
    assert!(
        message.contains("north") && message.contains("shard_id"),
        "the error must name the bad value and the field: {message}"
    );
}

#[test]
fn parse_shard_id_filter_blank_or_missing_is_not_an_error() {
    assert_eq!(
        parse_shard_id_filter("shard_id", None),
        (None, String::new(), None)
    );
    assert_eq!(
        parse_shard_id_filter("shard_id", Some("   ")),
        (None, String::new(), None)
    );
}

#[test]
fn render_dead_letter_filters_shows_inline_errors() {
    let filters = DeadLetterUiFilters::default();
    let filter_raw = DeadLetterUiFilterRaw {
        task_kind: "zombie".to_string(),
        task_kind_error: Some(
            "Unknown task_kind 'zombie'; expected Activity or Workflow. Filter not applied."
                .to_string(),
        ),
        failed_after: "not-a-date".to_string(),
        failed_after_error: Some(
            "Invalid failed_after; expected RFC 3339 timestamp. Filter not applied.".to_string(),
        ),
        failed_before: String::new(),
        failed_before_error: None,
        shard_id: "north".to_string(),
        shard_id_error: Some(
            "Invalid shard_id 'north'; expected a whole number. Filter not applied.".to_string(),
        ),
    };
    let html =
        render_dead_letter_filters(&filters, &filter_raw, DEFAULT_DLQ_PAGE_SIZE, "", None, None)
            .into_string();
    assert!(
        html.contains("field-error") && html.contains("zombie"),
        "task_kind error must render inline: {html}"
    );
    assert!(
        html.contains("option value=\"zombie\" selected"),
        "the invalid task_kind must be echoed back as the selected option: {html}"
    );
    assert!(
        html.contains("not-a-date"),
        "failed_after error and raw text must render inline: {html}"
    );
    assert!(
        html.contains("north") && html.contains("Invalid shard_id"),
        "shard_id error and raw text must render inline: {html}"
    );
}

/// PR #1420 regression guard, matching the #1378/#1333 follow-up. An invalid filter's raw text, not the parsed value
/// (always `None`), must survive into pagination and bulk-action hidden
/// fields. Otherwise the inline error vanishes on the very next click.
#[test]
fn build_dead_letter_query_string_carries_invalid_raw_values() {
    let filters = DeadLetterUiFilters::default();
    let filter_raw = DeadLetterUiFilterRaw {
        task_kind: "zombie".to_string(),
        task_kind_error: Some("bad task_kind".to_string()),
        failed_after: "not-a-date".to_string(),
        failed_after_error: Some("bad failed_after".to_string()),
        failed_before: String::new(),
        failed_before_error: None,
        shard_id: "north".to_string(),
        shard_id_error: Some("bad shard_id".to_string()),
    };
    let query =
        build_dead_letter_query_string(DEFAULT_DLQ_PAGE_SIZE, "", &filters, &filter_raw, None);
    assert!(
        query.contains("task_kind=zombie"),
        "invalid task_kind must round-trip: {query}"
    );
    assert!(
        query.contains("failed_after=not-a-date"),
        "invalid failed_after must round-trip: {query}"
    );
    assert!(
        query.contains("shard_id=north"),
        "invalid shard_id must round-trip: {query}"
    );
}

/// Same fix as the Workers page's own
/// `render_worker_pagination_shows_page_error`. An invalid `page` value
/// must render its error inline, above the Previous/Next controls.
/// This page has no backing form field for `page`.
#[test]
fn render_dead_letter_pagination_shows_page_error() {
    let filters = DeadLetterUiFilters::default();
    let filter_raw = DeadLetterUiFilterRaw::default();
    let html = render_dead_letter_pagination(
        0,
        DEFAULT_DLQ_PAGE_SIZE,
        "",
        false,
        &filters,
        &filter_raw,
        None,
        Some("Invalid page 'nope'; expected a whole number. Showing page 1."),
    )
    .into_string();
    assert!(
        html.contains("field-error") && html.contains("Invalid page 'nope'"),
        "the page error must render inline: {html}"
    );
}

/// Same fix as the Workflows/Workers pages' own
/// `build_query_string_preserves_invalid_limit_text_for_pagination`/
/// `build_worker_query_string_preserves_invalid_limit_text_for_pagination`:
/// `limit_raw` is non-empty only on a genuine parse failure. It must
/// override the resolved `limit` in the Next/Previous link instead of
/// being silently dropped alongside it.
#[test]
fn build_dead_letter_query_string_preserves_invalid_limit_text_for_pagination() {
    let filters = DeadLetterUiFilters::default();
    let filter_raw = DeadLetterUiFilterRaw::default();
    assert_eq!(
        build_dead_letter_query_string(
            DEFAULT_DLQ_PAGE_SIZE,
            "not-a-number",
            &filters,
            &filter_raw,
            None
        ),
        "&limit=not-a-number"
    );
}

/// Same "browser sanitizes an invalid number input to blank" defect the
/// Workflows/Workers pages already fixed
/// (`per_page_input_is_a_text_control_that_can_hold_invalid_text`). The
/// DLQ page's "Per page" field must be a text control too.
#[test]
fn dead_letter_per_page_input_is_a_text_control_that_can_hold_invalid_text() {
    let filters = DeadLetterUiFilters::default();
    let filter_raw = DeadLetterUiFilterRaw::default();
    let html = render_dead_letter_filters(
        &filters,
        &filter_raw,
        DEFAULT_DLQ_PAGE_SIZE,
        "not-a-number",
        Some("invalid limit 'not-a-number'"),
        None,
    )
    .into_string();
    assert!(
        html.contains(r#"input type="text" inputmode="numeric" pattern="[0-9]*" name="limit""#),
        "the Per page field must be a text control, not type=\"number\": {html}"
    );
    assert!(
        html.contains("value=\"not-a-number\""),
        "the operator's invalid input must be preserved: {html}"
    );
    assert!(
        html.contains("field-error") && html.contains("invalid limit"),
        "the limit error must render inline: {html}"
    );
}

/// PR #1420: a summary drilldown's "View entries" link
/// used to derive its `drill_raw` solely from the successfully parsed
/// filters. This silently dropped an invalid `failed_after`/
/// `failed_before` and its error, even though this function never
/// touches those two fields. The view toggle, refresh, and group-by
/// form all preserve that same invalid value. The drilldown link must
/// not be the one exception.
#[test]
fn dlq_summary_drilldown_href_preserves_invalid_failed_after() {
    use autumn_harvest::dlq::DlqGroupDimension;

    let filters = DeadLetterUiFilters {
        workflow_name: Some("invoice_workflow".to_string()),
        ..DeadLetterUiFilters::default()
    };
    let filter_raw = DeadLetterUiFilterRaw {
        task_kind: String::new(),
        task_kind_error: None,
        failed_after: "not-a-date".to_string(),
        failed_after_error: Some("bad failed_after".to_string()),
        failed_before: String::new(),
        failed_before_error: None,
        shard_id: String::new(),
        shard_id_error: None,
    };
    let key = serde_json::json!({"workflow_name": "invoice_workflow"});
    let (href, _partial) = dlq_summary_drilldown_href(
        &key,
        &[DlqGroupDimension::WorkflowName],
        &filters,
        &filter_raw,
        DEFAULT_DLQ_PAGE_SIZE,
        "",
        None,
    );
    assert!(
        href.contains("failed_after=not-a-date"),
        "the drilldown link must preserve the invalid failed_after the \
         summary view had, not silently drop it: {href}"
    );
}

/// Same review: the `task_kind` field IS synthesized by this function,
/// for the `TaskType` group-by dimension. Its raw text is overwritten
/// to match the group's own key. It must not inherit a stale, unrelated
/// error the summary view happened to be showing.
#[test]
fn dlq_summary_drilldown_href_overwrites_task_kind_synthesized_from_group() {
    use autumn_harvest::dlq::DlqGroupDimension;

    let filters = DeadLetterUiFilters::default();
    let filter_raw = DeadLetterUiFilterRaw {
        task_kind: "zombie".to_string(),
        task_kind_error: Some("stale error from an unrelated typo".to_string()),
        failed_after: String::new(),
        failed_after_error: None,
        failed_before: String::new(),
        failed_before_error: None,
        shard_id: String::new(),
        shard_id_error: None,
    };
    let key = serde_json::json!({"task_type": "ACTIVITY"});
    let (href, _partial) = dlq_summary_drilldown_href(
        &key,
        &[DlqGroupDimension::TaskType],
        &filters,
        &filter_raw,
        DEFAULT_DLQ_PAGE_SIZE,
        "",
        None,
    );
    assert!(
        href.contains("task_kind=Activity"),
        "the drilldown must use the group's own task_type, not the \
         stale raw value: {href}"
    );
}

#[test]
fn state_badge_emits_class_and_label() {
    let html = state_badge("COMPLETED").into_string();
    assert!(html.contains("class=\"badge COMPLETED\""));
    assert!(html.contains(">COMPLETED<"));
}

#[test]
fn json_card_escapes_quotes_in_payload() {
    let value = serde_json::json!({ "hello": "world" });
    let html = json_card("Input", &value).into_string();
    assert!(html.contains("&quot;hello&quot;"));
    assert!(html.contains("&quot;world&quot;"));
    assert!(!html.contains("<script"));
}

// -- Workers page pure-logic unit tests --

fn fleet(total: usize, active: usize, stale: usize, errored: bool) -> WorkerFleetStats {
    WorkerFleetStats {
        total,
        active,
        draining: 0,
        stopped: total.saturating_sub(active),
        stale,
        any_shard_errored: errored,
    }
}

#[test]
fn banner_healthy_when_active_no_stale() {
    let stats = fleet(2, 2, 0, false);
    assert_eq!(determine_banner_state(&stats), Some(BannerState::Healthy));
}

#[test]
fn banner_degraded_when_stale_workers_exist() {
    let stats = fleet(3, 2, 1, false);
    assert_eq!(determine_banner_state(&stats), Some(BannerState::Degraded));
}

#[test]
fn banner_unhealthy_when_no_active_workers() {
    let stats = fleet(2, 0, 0, false);
    assert_eq!(determine_banner_state(&stats), Some(BannerState::Unhealthy));
}

#[test]
fn banner_none_when_empty_fleet_and_no_errors() {
    let stats = fleet(0, 0, 0, false);
    assert_eq!(determine_banner_state(&stats), None);
}

#[test]
fn banner_degraded_when_shard_error_and_no_active_workers() {
    // Shard errored: state is partially unknown, so Degraded not Unhealthy.
    let stats = fleet(0, 0, 0, true);
    assert_eq!(determine_banner_state(&stats), Some(BannerState::Degraded));
}

#[test]
fn banner_degraded_when_shard_errored_even_if_healthy_otherwise() {
    let stats = fleet(3, 3, 0, true);
    assert_eq!(determine_banner_state(&stats), Some(BannerState::Degraded));
}

#[test]
fn banner_as_str_round_trips() {
    assert_eq!(BannerState::Healthy.as_str(), "Healthy");
    assert_eq!(BannerState::Degraded.as_str(), "Degraded");
    assert_eq!(BannerState::Unhealthy.as_str(), "Unhealthy");
}

#[test]
fn relative_time_just_now_for_recent() {
    let ts = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(2);
    assert_eq!(relative_time(ts), "just now");
}

#[test]
fn relative_time_seconds_ago() {
    let ts = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(20);
    assert_eq!(relative_time(ts), "20s ago");
}

#[test]
fn relative_time_minutes_ago() {
    let ts = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(90);
    assert_eq!(relative_time(ts), "1m ago");
}

#[test]
fn relative_time_hours_ago() {
    let ts = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(7200);
    assert_eq!(relative_time(ts), "2h ago");
}

#[test]
fn build_worker_query_string_empty_defaults() {
    assert_eq!(
        build_worker_query_string(DEFAULT_PAGE_SIZE, "", "", "", "", None),
        ""
    );
}

#[test]
fn build_worker_query_string_includes_all_params() {
    let q = build_worker_query_string(10, "", "Active", "1", "true", None);
    assert!(q.contains("limit=10"));
    assert!(q.contains("status=Active"));
    assert!(q.contains("shard=1"));
    assert!(q.contains("stale=true"));
}

/// GREEN — the fix under test: an invalid raw value is carried through
/// verbatim. A caller would otherwise have parsed it to `None`/`false`
/// and lost it. So a Next/Previous click does not drop the
/// still-unresolved filter and its inline error (#1378).
#[test]
fn build_worker_query_string_carries_invalid_raw_values() {
    let q = build_worker_query_string(DEFAULT_PAGE_SIZE, "", "zombie", "north", "True", None);
    assert!(
        q.contains("status=zombie"),
        "an invalid status must still round-trip through pagination: {q}"
    );
    assert!(
        q.contains("shard=north"),
        "an invalid shard must still round-trip through pagination: {q}"
    );
    assert!(
        q.contains("stale=True"),
        "an invalid stale value must still round-trip through pagination: {q}"
    );
}

/// PR #1560, as for the Workflows page's
/// `build_query_string_preserves_invalid_limit_text_for_pagination`.
/// `limit_raw` is non-empty only on a genuine parse failure. It must
/// override the resolved `limit` in the Next/Previous link rather than
/// being silently dropped alongside it.
#[test]
fn build_worker_query_string_preserves_invalid_limit_text_for_pagination() {
    assert_eq!(
        build_worker_query_string(DEFAULT_PAGE_SIZE, "not-a-number", "", "", "", None),
        "&limit=not-a-number"
    );
}

#[test]
fn layout_includes_workers_nav_link() {
    let body = html! { p { "test" } };
    let html = layout("Test", &body, "", None).into_string();
    assert!(
        html.contains("workers"),
        "layout must include a Workers nav link"
    );
}

#[test]
fn worker_status_badge_shows_stale_annotation() {
    let html = worker_status_badge("Active", true).into_string();
    assert!(html.contains("stale"));
    assert!(html.contains("Active"));
}

#[test]
fn worker_status_badge_no_annotation_when_healthy() {
    let html = worker_status_badge("Active", false).into_string();
    assert!(html.contains("Active"));
    assert!(!html.contains("stale"));
}

// -- Schedule page pure-logic unit tests --

fn make_schedule(
    workflow_name: Option<&str>,
    dag_name: Option<&str>,
    is_paused: bool,
) -> HarvestSchedule {
    HarvestSchedule {
        id: uuid::Uuid::new_v4(),
        dag_name: dag_name.map(str::to_string),
        schedule_expr: Some("0 * * * *".to_string()),
        timezone: "UTC".to_string(),
        catchup: false,
        max_active_runs: 1,
        is_paused,
        last_run_at: None,
        next_run_at: None,
        created_at: jiff::Timestamp::now(),
        updated_at: jiff::Timestamp::now(),
        workflow_name: workflow_name.map(str::to_string),
        workflow_input: None,
        queue_name: None,
        paused_at: None,
        paused_by: None,
        pause_reason: None,
        jitter_secs: 0,
        overlap_policy: "skip".to_string(),
        buffered_runs: serde_json::json!([]),
        buffer_all_max: 100,
        calendar_name: None,
        skip_policy: "skip".to_string(),
        fire_claim_token: None,
        fire_claimed_until: None,
        consecutive_failure_limit: None,
        consecutive_failure_count: 0,
        auto_paused_at: None,
        end_at: None,
        max_runs: None,
        runs_started: 0,
        exhausted_at: None,
        exhausted_reason: None,
        catchup_policy: None,
        catchup_window_secs: None,
        last_catchup_dropped: 0,
        last_catchup_at: None,
        retry_policy: None,
    }
}

#[test]
fn schedule_filter_matches_all_when_empty() {
    let filters = ScheduleUiFilters::default();
    let wf = make_schedule(Some("my_workflow"), None, false);
    let dag = make_schedule(None, Some("my_dag"), true);
    assert!(filters.matches(ShardId::new(0), &wf));
    assert!(filters.matches(ShardId::new(0), &dag));
}

#[test]
fn schedule_filter_kind_workflow_excludes_dags() {
    let filters = ScheduleUiFilters {
        kind: ScheduleKindFilter::Workflow,
        ..Default::default()
    };
    let wf = make_schedule(Some("wf"), None, false);
    let dag = make_schedule(None, Some("dag"), false);
    assert!(filters.matches(ShardId::new(0), &wf));
    assert!(!filters.matches(ShardId::new(0), &dag));
}

#[test]
fn schedule_filter_kind_dag_excludes_workflows() {
    let filters = ScheduleUiFilters {
        kind: ScheduleKindFilter::Dag,
        ..Default::default()
    };
    let wf = make_schedule(Some("wf"), None, false);
    let dag = make_schedule(None, Some("dag"), false);
    assert!(!filters.matches(ShardId::new(0), &wf));
    assert!(filters.matches(ShardId::new(0), &dag));
}

#[test]
fn schedule_filter_paused_excludes_active() {
    let filters = ScheduleUiFilters {
        paused: SchedulePausedFilter::Paused,
        ..Default::default()
    };
    let active = make_schedule(Some("wf"), None, false);
    let paused = make_schedule(Some("wf2"), None, true);
    assert!(!filters.matches(ShardId::new(0), &active));
    assert!(filters.matches(ShardId::new(0), &paused));
}

#[test]
fn schedule_filter_active_excludes_paused() {
    let filters = ScheduleUiFilters {
        paused: SchedulePausedFilter::Active,
        ..Default::default()
    };
    let active = make_schedule(Some("wf"), None, false);
    let paused = make_schedule(Some("wf2"), None, true);
    assert!(filters.matches(ShardId::new(0), &active));
    assert!(!filters.matches(ShardId::new(0), &paused));
}

#[test]
fn schedule_filter_target_substring_match() {
    let filters = ScheduleUiFilters {
        target: Some("payment".to_string()),
        ..Default::default()
    };
    let matching = make_schedule(Some("payment_workflow"), None, false);
    let other = make_schedule(Some("invoice_workflow"), None, false);
    assert!(filters.matches(ShardId::new(0), &matching));
    assert!(!filters.matches(ShardId::new(0), &other));
}

#[test]
fn schedule_filter_target_case_insensitive() {
    let filters = ScheduleUiFilters {
        target: Some("PAYMENT".to_string()),
        ..Default::default()
    };
    let matching = make_schedule(Some("payment_workflow"), None, false);
    assert!(filters.matches(ShardId::new(0), &matching));
}

#[test]
fn schedule_filter_shard_id_match() {
    let filters = ScheduleUiFilters {
        shard_id: Some(1),
        ..Default::default()
    };
    let row = make_schedule(Some("wf"), None, false);
    assert!(filters.matches(ShardId::new(1), &row));
    assert!(!filters.matches(ShardId::new(0), &row));
}

#[test]
fn schedule_state_badge_paused() {
    let html = schedule_state_badge(true).into_string();
    assert!(html.contains("Paused"));
}

#[test]
fn schedule_state_badge_active() {
    let html = schedule_state_badge(false).into_string();
    assert!(html.contains("Active"));
}

#[test]
fn schedule_kind_distribution_empty() {
    assert_eq!(schedule_kind_distribution(&[]), "");
}

#[test]
fn schedule_kind_distribution_workflow_only() {
    let row = make_schedule(Some("wf"), None, false);
    assert_eq!(
        schedule_kind_distribution(&[(ShardId::UNENCODED, row)]),
        "1 Workflow"
    );
}

#[test]
fn schedule_kind_distribution_dag_only() {
    let row = make_schedule(None, Some("my_dag"), false);
    assert_eq!(
        schedule_kind_distribution(&[(ShardId::UNENCODED, row)]),
        "1 Dag"
    );
}

#[test]
fn schedule_kind_distribution_mixed() {
    let wf = make_schedule(Some("wf"), None, false);
    let dag1 = make_schedule(None, Some("dag_a"), false);
    let dag2 = make_schedule(None, Some("dag_b"), false);
    let rows = vec![
        (ShardId::UNENCODED, wf),
        (ShardId::UNENCODED, dag1),
        (ShardId::UNENCODED, dag2),
    ];
    assert_eq!(schedule_kind_distribution(&rows), "1 Workflow, 2 Dag");
}

#[test]
fn build_schedule_query_string_omits_defaults() {
    let filters = ScheduleUiFilters::default();
    let filter_raw = ScheduleUiFilterRaw::default();
    assert_eq!(
        build_schedule_query_string(DEFAULT_SCHEDULE_PAGE_SIZE, "", &filters, &filter_raw, None),
        ""
    );
}

#[test]
fn build_schedule_query_string_includes_all_params() {
    let filters = ScheduleUiFilters {
        target: Some("payment".to_string()),
        kind: ScheduleKindFilter::Workflow,
        paused: SchedulePausedFilter::Paused,
        health: ScheduleHealthFilter::Unhealthy,
        shard_id: Some(2),
    };
    let filter_raw = ScheduleUiFilterRaw {
        kind: "Workflow".to_string(),
        paused: "Paused".to_string(),
        health: "Unhealthy".to_string(),
        shard_id: "2".to_string(),
        ..ScheduleUiFilterRaw::default()
    };
    let q = build_schedule_query_string(10, "", &filters, &filter_raw, Some(30));
    assert!(q.contains("health=Unhealthy"), "missing health: {q}");
    assert!(q.contains("limit=10"), "missing limit: {q}");
    assert!(q.contains("target=payment"), "missing target: {q}");
    assert!(q.contains("kind=Workflow"), "missing kind: {q}");
    assert!(q.contains("paused=Paused"), "missing paused: {q}");
    assert!(q.contains("shard_id=2"), "missing shard_id: {q}");
    assert!(q.contains("refresh=30"), "missing refresh: {q}");
}

/// GREEN — the fix under test: an invalid raw value is carried through
/// verbatim. A caller would otherwise have parsed it to `All`/`None`
/// and lost it. A Next/Previous click or bulk-action resubmit must not
/// drop the still-unresolved filter and its inline error. Same
/// contract as `build_dead_letter_query_string` on the DLQ page.
#[test]
fn build_schedule_query_string_carries_invalid_raw_values() {
    let filters = ScheduleUiFilters::default();
    let filter_raw = ScheduleUiFilterRaw {
        kind: "zombie".to_string(),
        kind_error: Some("bad kind".to_string()),
        shard_id: "north".to_string(),
        shard_id_error: Some("bad shard_id".to_string()),
        ..ScheduleUiFilterRaw::default()
    };
    let q =
        build_schedule_query_string(DEFAULT_SCHEDULE_PAGE_SIZE, "", &filters, &filter_raw, None);
    assert!(
        q.contains("kind=zombie"),
        "an invalid kind must still round-trip through pagination: {q}"
    );
    assert!(
        q.contains("shard_id=north"),
        "an invalid shard_id must still round-trip through pagination: {q}"
    );
}

/// Same fix as the Workflows/Workers/DLQ pages' own
/// `build_query_string_preserves_invalid_limit_text_for_pagination`/
/// `build_worker_query_string_preserves_invalid_limit_text_for_pagination`/
/// `build_dead_letter_query_string_preserves_invalid_limit_text_for_pagination`:
/// `limit_raw` is non-empty only on a genuine parse failure. It must
/// override the resolved `limit` in the Next/Previous link instead of
/// being silently dropped alongside it.
#[test]
fn build_schedule_query_string_preserves_invalid_limit_text_for_pagination() {
    let filters = ScheduleUiFilters::default();
    let filter_raw = ScheduleUiFilterRaw::default();
    assert_eq!(
        build_schedule_query_string(
            DEFAULT_SCHEDULE_PAGE_SIZE,
            "not-a-number",
            &filters,
            &filter_raw,
            None
        ),
        "&limit=not-a-number"
    );
}

#[test]
fn layout_schedules_has_nav_link() {
    let body = html! { p { "test" } };
    let html = layout_schedules("Test", &body, None, "", "").into_string();
    assert!(
        html.contains("schedules"),
        "layout_schedules must include schedules link"
    );
    assert!(
        html.contains("Workflows"),
        "layout_schedules must include workflows link"
    );
    assert!(
        html.contains("Workers"),
        "layout_schedules must include workers link"
    );
}

#[test]
fn layout_schedules_auto_refresh_tag() {
    let body = html! { p { "test" } };
    let html_with = layout_schedules("T", &body, Some(30), "", "schedules?page=0").into_string();
    assert!(html_with.contains("http-equiv=\"refresh\""));
    assert!(html_with.contains(r#"content="30; url=schedules?page=0""#));
    let html_without = layout_schedules("T", &body, None, "", "").into_string();
    assert!(!html_without.contains("http-equiv=\"refresh\""));
}

/// PR #1437: a targetless `meta refresh` would reload this page's
/// own URL. If that URL still carries `flash=...`
/// (as it does right after a bulk pause/resume redirect), every
/// auto-refresh interval re-announces and re-focuses the same stale
/// message. The tag must instead point `url=` at the flash-free
/// target the caller supplies. `layout_dead_letters` already applies
/// the same fix (PR #1396).
#[test]
fn layout_schedules_refresh_tag_targets_flash_free_url() {
    let body = html! { p { "test" } };
    let html =
        layout_schedules("Test", &body, Some(30), "", "schedules?kind=Workflow").into_string();
    assert!(
        html.contains(r#"content="30; url=schedules?kind=Workflow""#),
        "refresh tag must target the flash-free URL: {html}"
    );
}

/// PR #1396's own review class, applied to the Schedules page. The
/// auto-refresh target must keep the operator on the page they were
/// reading, not bounce them to page 0.
#[test]
fn schedules_page_refresh_target_preserves_current_page() {
    let filters = ScheduleUiFilters::default();
    let filter_raw = ScheduleUiFilterRaw::default();
    let html = render_schedules_page(
        &[],
        &[],
        false,
        &filters,
        &filter_raw,
        &std::collections::HashMap::new(),
        2,
        50,
        "",
        false,
        0,
        "",
        "",
        Some(30),
        None,
        None,
        None,
        None,
    )
    .into_string();
    assert!(
        html.contains("url=schedules?page=2"),
        "refresh target must preserve page=2: {html}"
    );
}

/// Same fix as the DLQ page's own
/// `render_dead_letter_pagination_shows_page_error`. An invalid `page`
/// value must render its error inline, above the Previous/Next
/// controls. This page has no backing form field for `page`.
#[test]
fn render_schedule_pagination_shows_page_error() {
    let filters = ScheduleUiFilters::default();
    let filter_raw = ScheduleUiFilterRaw::default();
    let html = render_schedule_pagination(
        0,
        DEFAULT_SCHEDULE_PAGE_SIZE,
        "",
        false,
        &filters,
        &filter_raw,
        None,
        Some("Invalid page 'nope'; expected a whole number. Showing page 1."),
    )
    .into_string();
    assert!(
        html.contains("field-error") && html.contains("Invalid page 'nope'"),
        "the page error must render inline: {html}"
    );
}

/// Same "browser sanitizes an invalid number input to blank" defect the
/// Workflows/Workers/DLQ pages already fixed
/// (`per_page_input_is_a_text_control_that_can_hold_invalid_text`). The
/// Schedules page's "Per page" field must be a text control too.
#[test]
fn schedule_per_page_input_is_a_text_control_that_can_hold_invalid_text() {
    let filters = ScheduleUiFilters::default();
    let filter_raw = ScheduleUiFilterRaw::default();
    let html = render_schedule_filters(
        &filters,
        &filter_raw,
        DEFAULT_SCHEDULE_PAGE_SIZE,
        "not-a-number",
        Some("invalid limit 'not-a-number'"),
        None,
    )
    .into_string();
    assert!(
        html.contains(r#"input type="text" inputmode="numeric" pattern="[0-9]*" name="limit""#),
        "the Per page field must be a text control, not type=\"number\": {html}"
    );
    assert!(
        html.contains("value=\"not-a-number\""),
        "the operator's invalid input must be preserved: {html}"
    );
    assert!(
        html.contains("field-error") && html.contains("invalid limit"),
        "the limit error must render inline: {html}"
    );
}

#[test]
fn layout_includes_schedules_nav_link() {
    let body = html! { p { "test" } };
    let html = layout("Test", &body, "", None).into_string();
    assert!(
        html.contains("schedules"),
        "layout must include schedules nav link"
    );
    assert!(html.contains("dags"), "layout must include dags nav link");
}

#[test]
fn render_dag_list_includes_operational_columns() {
    let dags = vec![DagUiSummary {
        name: "payments".to_string(),
        schedule_expr: Some("0 * * * *".to_string()),
        task_count: 9,
        is_paused: true,
        next_run_at: None,
        max_active_runs: 3,
        catchup: false,
    }];
    let html = render_dag_list(&dags, &[]).into_string();
    assert!(html.contains("Paused"));
    assert!(html.contains("Next Run"));
    assert!(html.contains("Max Active"));
    assert!(html.contains("Catchup"));
    assert!(html.contains("payments"));
}

#[test]
fn render_dag_list_surfaces_schedule_shard_errors() {
    let html =
        render_dag_list(&[], &[(ShardId::new(2), "connection refused".to_string())]).into_string();

    assert!(html.contains("Shard 2 unavailable"));
    assert!(html.contains("connection refused"));
}

#[test]
fn dag_schedule_row_merge_preserves_runtime_formatted_expression() {
    let mut summary = DagUiSummary {
        name: "subsecond".to_string(),
        schedule_expr: Some("@every 0.500000000s".to_string()),
        task_count: 1,
        is_paused: false,
        next_run_at: None,
        max_active_runs: 1,
        catchup: false,
    };
    let mut row = make_schedule(None, Some("subsecond"), true);
    row.schedule_expr = Some("interval:0".to_string());
    row.max_active_runs = 3;
    row.catchup = true;

    merge_dag_schedule_row(&mut summary, &row);

    assert_eq!(
        summary.schedule_expr.as_deref(),
        Some("@every 0.500000000s")
    );
    assert!(summary.is_paused);
    assert_eq!(summary.max_active_runs, 3);
    assert!(summary.catchup);
}

#[test]
fn dag_schedule_row_merge_uses_persisted_expression_when_runtime_has_none() {
    let mut summary = DagUiSummary {
        name: "manualish".to_string(),
        schedule_expr: None,
        task_count: 1,
        is_paused: false,
        next_run_at: None,
        max_active_runs: 1,
        catchup: false,
    };
    let row = make_schedule(None, Some("manualish"), false);

    merge_dag_schedule_row(&mut summary, &row);

    assert_eq!(summary.schedule_expr.as_deref(), Some("0 * * * *"));
}

#[test]
fn layout_dag_detail_refresh_tag() {
    let body = html! { p { "x" } };
    let html = layout_dag_detail("D", &body, "", Some(30)).into_string();
    assert!(html.contains("http-equiv=\"refresh\""));
    assert!(html.contains("content=\"30\""));
}

// Issue #957: every non-current run in the list must link to its own graph
// via `?run=`. The currently-shown run is marked "current" rather than
// linked. An operator can then inspect an older run's graph from the page
// instead of hand-building the query URL.
#[test]
fn render_dag_run_rows_links_each_run_to_its_graph_and_marks_current() {
    let mut run_a = stub_execution();
    run_a.id = uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
    let mut run_b = stub_execution();
    run_b.id = uuid::Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
    let runs = vec![run_a.clone(), run_b.clone()];

    // run_a is the selected/current run.
    let html = render_dag_run_rows(&runs, Some(run_a.id)).into_string();

    // The non-current run (run_b) is reachable as a graph via `?run=<id>`,
    // with the id url-encoded.
    let expected_href = format!("?run={}", url_encode(&run_b.id.to_string()));
    assert!(
        html.contains(&format!("href=\"{expected_href}\"")),
        "non-current run must link to its graph via ?run=; html={html}"
    );

    // The current run is marked, not linked to a graph.
    assert!(
        html.contains("(current)"),
        "current run must be marked; html={html}"
    );
    assert!(
        !html.contains(&format!("?run={}", url_encode(&run_a.id.to_string()))),
        "current run must NOT carry a ?run= graph link; html={html}"
    );

    // The secondary workflow-detail link is preserved for every run.
    assert!(html.contains(&format!("../workflows/{}", run_a.id)));
    assert!(html.contains(&format!("../workflows/{}", run_b.id)));
}

#[test]
fn render_dag_list_uses_dag_active_nav() {
    let dags = vec![];
    let html = render_dag_list(&dags, &[]).into_string();
    assert!(html.contains("class=\"active\" href=\"dags\""));
}

#[test]
fn dag_run_selection_accepts_valid_requested_run_not_in_display_page() {
    let requested = uuid::Uuid::from_u128(1);
    let newest_listed = uuid::Uuid::from_u128(2);

    assert_eq!(
        resolve_dag_run_selection(true, Some(requested), Some(newest_listed)).unwrap(),
        Some(requested)
    );
}

#[test]
fn dag_run_selection_unknown_requested_run_is_not_found_never_falls_back() {
    // Issue #957 AC7: an explicitly-provided-but-unknown `?run=` renders the
    // 404 message; it must NOT silently substitute the latest run.
    let newest_listed = uuid::Uuid::from_u128(2);
    assert!(
        resolve_dag_run_selection(true, None, Some(newest_listed)).is_err(),
        "an unknown present `?run=` must be a not-found, never a fallback"
    );
}

#[test]
fn dag_run_selection_omitted_run_defaults_to_latest() {
    let newest_listed = uuid::Uuid::from_u128(2);
    assert_eq!(
        resolve_dag_run_selection(false, None, Some(newest_listed)).unwrap(),
        Some(newest_listed),
        "an omitted `?run=` defaults to the latest run"
    );
}

#[test]
fn dag_run_selection_omitted_run_with_no_runs_is_none() {
    assert_eq!(
        resolve_dag_run_selection(false, None, None).unwrap(),
        None,
        "an omitted `?run=` on a DAG with no runs selects nothing (no 404)"
    );
}

#[test]
fn dag_run_shard_matches_router_dag_owner() {
    let router = autumn_harvest::ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1), ShardId::new(2)],
        vec![ShardId::new(0), ShardId::new(1), ShardId::new(2)],
        ShardId::new(0),
    );

    assert_eq!(
        dag_run_shard(&router, "daily_etl"),
        router.pick_for_dag("daily_etl")
    );
}

fn task_queue_item_for_activity(activity_name: &str, state: &str) -> TaskQueueItem {
    let now = Timestamp::now();
    TaskQueueItem {
        id: uuid::Uuid::new_v4(),
        queue_name: "default".to_string(),
        task_type: "ACTIVITY".to_string(),
        workflow_exec_id: Some(uuid::Uuid::new_v4()),
        activity_name: Some(activity_name.to_string()),
        activity_id: None,
        input: Value::Null,
        state: state.to_string(),
        priority: 0,
        worker_id: None,
        attempt: 0,
        max_attempts: 1,
        scheduled_at: now,
        started_at: None,
        completed_at: None,
        last_heartbeat_at: None,
        heartbeat_details: None,
        heartbeat_timeout: None,
        start_to_close: None,
        schedule_to_start: None,
        retry_policy: None,
        output: None,
        error: None,
        sticky_worker_id: None,
        sticky_until: None,
        sticky_timeout: None,
        trace_context: None,
        concurrency_key: None,
        concurrency_cap: None,
        required_build_id: None,
        rate_limit_key: None,
        crash_strikes: 0,
        schedule_to_close_at: None,
        required_capabilities: None,
        context_headers: None,
        created_at: Some(now),
        wake_requested: false,
        session_id: None,
        capability_misses: 0,
        capability_miss_workers: Vec::new(),
        capability_miss_handler: None,
        timer_fires_at: None,
        handler_started_attempt: None,
        timed_out_claims: None,
        handler_started_at: None,
        new_start: false,
        fairness_key: None,
    }
}

#[test]
fn format_run_duration_renders_elapsed_time() {
    let start = Timestamp::now();
    let end = start + jiff::SignedDuration::from_secs(125);
    assert_eq!(format_run_duration(start, Some(end)), "2m 5s");
}

#[test]
fn schedule_expr_preserves_subsecond_interval() {
    let expr =
        schedule_expr_for_ui_summary(&Schedule::Interval(std::time::Duration::from_millis(500)));
    assert_eq!(expr, "@every 0.500000000s");
}

#[test]
fn schedule_kind_filter_parse_roundtrips() {
    assert!(matches!(
        ScheduleKindFilter::parse("").unwrap(),
        ScheduleKindFilter::All
    ));
    assert!(matches!(
        ScheduleKindFilter::parse("Workflow").unwrap(),
        ScheduleKindFilter::Workflow
    ));
    assert!(matches!(
        ScheduleKindFilter::parse("Dag").unwrap(),
        ScheduleKindFilter::Dag
    ));
    assert!(ScheduleKindFilter::parse("bogus").is_err());
}

#[test]
fn schedule_paused_filter_parse_roundtrips() {
    assert!(matches!(
        SchedulePausedFilter::parse("").unwrap(),
        SchedulePausedFilter::All
    ));
    assert!(matches!(
        SchedulePausedFilter::parse("Paused").unwrap(),
        SchedulePausedFilter::Paused
    ));
    assert!(matches!(
        SchedulePausedFilter::parse("Active").unwrap(),
        SchedulePausedFilter::Active
    ));
    assert!(SchedulePausedFilter::parse("maybe").is_err());
}

// -- Issue #279: history event count and continue-as-new threshold --

fn stub_execution() -> autumn_harvest::models::WorkflowExecution {
    use jiff::Timestamp;
    use uuid::Uuid;
    autumn_harvest::models::WorkflowExecution {
        migrated_to_shard: None,
        migrated_at: None,
        quota_key: None,
        id: Uuid::new_v4(),
        workflow_name: "test_workflow".to_string(),
        workflow_id: "wf-1".to_string(),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        state: "RUNNING".to_string(),
        input: serde_json::json!(null),
        output: None,
        error: None,
        parent_id: None,
        sticky_worker_id: None,
        queue_name: "default".to_string(),
        started_at: Timestamp::now(),
        completed_at: None,
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: None,
        created_at: Timestamp::now(),
        assigned_build_id: None,
        parent_close_policy: None,
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        sla_deadline_at: None,
        sla_breached: false,
        sla_breached_at: None,
        paused_at: None,
        pause_reason: None,
        pause_actor: None,
        current_details: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: None,
        retry_of_exec_id: None,
        origin: None,
        nd_blocked_at: None,
        nd_block_reason: None,
        nd_block_count: 0,
        completion_callbacks: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        legal_hold_set_at: None,
        legal_hold_until: None,
        legal_hold_reason: None,
        legal_hold_actor: None,
        start_source: None,
        start_source_ref: None,
        started_by: None,
        history_bloat_warned_at: None,
        triage_note: None,
        migrated_run_terminal_at: None,
        rebalance: autumn_harvest::models::RebalanceMarkers::default(),
        tenant: None,
    }
}

fn stub_blocked_on() -> BlockedOnData {
    BlockedOnData {
        activities: vec![],
        external_tasks: vec![],
        timers: vec![],
        signals: vec![],
        heartbeat_details_cap: 0,
        heartbeat_caps: std::collections::HashMap::new(),
        awaitables: None,
    }
}

// ── Issue #608 / PR #936: decode only rendered detail fields ─────

/// Reversing test codec so an envelope is distinguishable from plaintext.
#[derive(Debug)]
struct ReverseUiCodec;

impl autumn_harvest::payload_codec::PayloadCodec for ReverseUiCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        let mut v = raw.to_vec();
        v.reverse();
        Ok(v)
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        let mut v = encoded.to_vec();
        v.reverse();
        Ok(v)
    }
}

fn ui_test_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseUiCodec));
    codecs
}

/// Builds a well-formed `reverse` codec envelope for `plain` via the
/// public `encode_event` round-trip (mirrors the integration fixture).
fn ui_envelope(plain: &Value) -> Value {
    let event = autumn_harvest::WorkflowEvent::WorkflowCompleted {
        output: plain.clone(),
    };
    let encoded = ui_test_codecs().encode_event(&event).expect("encode event");
    encoded["data"]["output"].clone()
}

fn stub_timeline_event(event_data: Value) -> HarvestEvent {
    HarvestEvent {
        id: 1,
        workflow_exec_id: uuid::Uuid::new_v4(),
        event_id: 0,
        event_type: "ActivityScheduled".to_string(),
        event_data,
        timestamp: Timestamp::now(),
    }
}

fn stub_pending_signal(payload: Value) -> HarvestSignal {
    HarvestSignal {
        id: uuid::Uuid::new_v4(),
        workflow_exec_id: uuid::Uuid::new_v4(),
        signal_name: "approval".to_string(),
        payload,
        received_at: Timestamp::now(),
        consumed: false,
        idempotency_key: None,
    }
}

/// PR #936: the pending-activity `input` and pending-signal payloads are
/// never rendered by the detail page. So they must not be decoded and must
/// not count toward the `payload.decode_read` audit outcome. Envelopes there
/// stay untouched and the outcome stays empty. No audit row is written for
/// a page whose only envelopes are hidden.
#[test]
fn hidden_detail_fields_are_not_decoded_and_never_touch_the_audit_outcome() {
    let codecs = ui_test_codecs();
    let mut execution = stub_execution();
    let mut timeline: Vec<HarvestEvent> = vec![];

    let input_envelope = ui_envelope(&serde_json::json!({"card": "pii-task-input"}));
    let signal_envelope = ui_envelope(&serde_json::json!({"approver": "pii-signal"}));
    let mut task = task_queue_item_for_activity("charge_card", "PENDING");
    task.input = input_envelope.clone();
    let mut blocked_on = stub_blocked_on();
    blocked_on.activities.push(task);
    blocked_on
        .signals
        .push(stub_pending_signal(signal_envelope.clone()));

    let outcome = decode_workflow_detail_rendered_fields(
        &codecs,
        &mut execution,
        &mut timeline,
        &mut blocked_on,
    );

    assert_eq!(outcome.decoded, 0, "hidden fields must not be decoded");
    assert_eq!(outcome.failed, 0, "hidden fields must not be marked");
    assert!(
        !outcome.touched(),
        "a page whose only envelopes are hidden must not write an audit row"
    );
    assert_eq!(
        blocked_on.activities[0].input, input_envelope,
        "the pending-activity input must keep its stored envelope"
    );
    assert_eq!(
        blocked_on.signals[0].payload, signal_envelope,
        "the pending-signal payload must keep its stored envelope"
    );
}

/// The fields the detail page renders are decoded: execution payload
/// fields, timeline event payloads, and heartbeat checkpoints. The audit
/// outcome counts exactly those.
#[test]
fn rendered_detail_fields_are_decoded_and_counted_exactly() {
    let codecs = ui_test_codecs();
    let mut execution = stub_execution();
    execution.input = ui_envelope(&serde_json::json!({"user": "pii-exec-input"}));
    let mut timeline = vec![stub_timeline_event(serde_json::json!({
        "type": "ActivityScheduled",
        "data": { "input": ui_envelope(&serde_json::json!({"card": "pii-event"})) },
    }))];

    let checkpoint_envelope = ui_envelope(&serde_json::json!({"progress": "pii-checkpoint"}));
    let input_envelope = ui_envelope(&serde_json::json!({"card": "pii-task-input"}));
    let mut task = task_queue_item_for_activity("charge_card", "RUNNING");
    task.input = input_envelope.clone();
    task.heartbeat_details = Some(checkpoint_envelope);
    let mut blocked_on = stub_blocked_on();
    blocked_on.activities.push(task);

    let outcome = decode_workflow_detail_rendered_fields(
        &codecs,
        &mut execution,
        &mut timeline,
        &mut blocked_on,
    );

    assert_eq!(
        (outcome.decoded, outcome.failed),
        (3, 0),
        "exactly the three surfaced envelopes are decoded"
    );
    assert_eq!(
        execution.input,
        serde_json::json!({"user": "pii-exec-input"}),
        "the rendered execution input must be decoded"
    );
    assert_eq!(
        timeline[0].event_data["data"]["input"],
        serde_json::json!({"card": "pii-event"}),
        "the rendered timeline event payload must be decoded"
    );
    assert_eq!(
        blocked_on.activities[0].heartbeat_details,
        Some(serde_json::json!({"progress": "pii-checkpoint"})),
        "the rendered heartbeat checkpoint must be decoded"
    );
    assert_eq!(
        blocked_on.activities[0].input, input_envelope,
        "the hidden pending-activity input must stay an envelope even when \
         its sibling checkpoint is decoded"
    );
}

#[test]
fn render_detail_shows_history_event_count_with_threshold() {
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let html = render_workflow_detail(
        &execution,
        42,
        &[],
        &[],
        &[],
        false,
        &[],
        0,
        &blocked,
        None,
        None,
        None,
        Some(10_000),
        &WorkflowLogsPanelData::default(),
        &WorkflowActionEcho::default(),
        false,
    )
    .into_string();

    assert!(
        html.contains("History events"),
        "metadata card must have a 'History events' label"
    );
    assert!(
        html.contains("42"),
        "metadata card must show the event count 42"
    );
    assert!(
        html.contains("10000") || html.contains("10,000"),
        "metadata card must show the threshold 10000"
    );
}

#[test]
fn render_detail_shows_threshold_absent_when_none() {
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let html = render_workflow_detail(
        &execution,
        5,
        &[],
        &[],
        &[],
        false,
        &[],
        0,
        &blocked,
        None,
        None,
        None,
        None,
        &WorkflowLogsPanelData::default(),
        &WorkflowActionEcho::default(),
        false,
    )
    .into_string();

    assert!(
        html.contains("History events"),
        "label should still appear when threshold is None"
    );
    assert!(
        html.contains('5'),
        "event count 5 should appear even without threshold"
    );
}

#[test]
fn render_detail_shows_custom_threshold() {
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let html = render_workflow_detail(
        &execution,
        300,
        &[],
        &[],
        &[],
        false,
        &[],
        0,
        &blocked,
        None,
        None,
        None,
        Some(500),
        &WorkflowLogsPanelData::default(),
        &WorkflowActionEcho::default(),
        false,
    )
    .into_string();

    assert!(html.contains("300"), "event count 300 must appear in HTML");
    assert!(
        html.contains("500"),
        "custom threshold 500 must appear in HTML"
    );
}

// ── Build Routing page unit tests (issue #362 — Red Phase) ─────────────

#[test]
fn layout_build_routing_has_active_nav_link() {
    let body = html! { p { "test" } };
    let html = layout_build_routing("Build Routing · Vantage", &body, None).into_string();
    assert!(
        html.contains("build-routing"),
        "layout_build_routing must include the build-routing nav link"
    );
    // The active link must be present
    assert!(
        html.contains("Build Routing"),
        "layout_build_routing must show 'Build Routing' label"
    );
}

#[test]
fn layout_includes_build_routing_nav_link() {
    let body = html! { p { "test" } };
    let html = layout("Test", &body, "", None).into_string();
    assert!(
        html.contains("build-routing"),
        "base layout must include a Build Routing nav link"
    );
}

#[test]
fn layout_workers_includes_build_routing_nav_link() {
    let body = html! { p { "test" } };
    let html = layout_workers("Test", &body, None).into_string();
    assert!(
        html.contains("build-routing"),
        "layout_workers must include a Build Routing nav link"
    );
}

#[test]
fn layout_dead_letters_includes_build_routing_nav_link() {
    let body = html! { p { "test" } };
    let html = layout_dead_letters("Test", &body, None, "").into_string();
    assert!(
        html.contains("build-routing"),
        "layout_dead_letters must include a Build Routing nav link"
    );
}

#[test]
fn layout_dead_letters_refresh_tag_targets_flash_free_url() {
    // A targetless `meta refresh` would reload this page's own URL.
    // If that URL still carries `flash=...`, every auto-refresh
    // interval re-announces and re-focuses the same stale message.
    // The tag must instead point `url=` at the flash-free target the
    // caller supplies.
    let body = html! { p { "test" } };
    let html =
        layout_dead_letters("Test", &body, Some(30), "../ui/dead-letters?limit=50").into_string();
    assert!(
        html.contains(r#"content="30; url=../ui/dead-letters?limit=50""#),
        "refresh tag must target the flash-free URL: {html}"
    );
}

#[test]
fn dead_letters_page_refresh_target_preserves_current_page() {
    // PR #1396 review: the auto-refresh target must keep the operator
    // on the page they were reading, not bounce them to page 0.
    let filters = DeadLetterUiFilters::default();
    let filter_raw = DeadLetterUiFilterRaw::default();
    let html = render_dead_letters_page(
        &filters,
        &filter_raw,
        &[],
        &[],
        false,
        2,
        50,
        "",
        false,
        0,
        Some(30),
        None,
        None,
        None,
        None,
    )
    .into_string();
    assert!(
        html.contains(r"url=../ui/dead-letters?page=2"),
        "refresh target must preserve page=2: {html}"
    );
}

#[test]
fn layout_schedules_includes_build_routing_nav_link() {
    let body = html! { p { "test" } };
    let html = layout_schedules("Test", &body, None, "", "").into_string();
    assert!(
        html.contains("build-routing"),
        "layout_schedules must include a Build Routing nav link"
    );
}

#[test]
fn render_build_routing_page_empty_state_shows_docs_link() {
    let html = render_build_routing_page(
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
        false,
        None,
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    assert!(
        html.contains("No build routing configured") || html.contains("No build policies"),
        "empty state must show a 'no policies' message"
    );
    assert!(
        html.contains("safe-deploy"),
        "empty state must link to safe-deploy runbook"
    );
}

#[test]
fn render_build_routing_page_shows_policy_details() {
    let policy = BuildPolicy {
        id: uuid::Uuid::new_v4(),
        queue_name: "test-queue".to_string(),
        build_id: "abc123".to_string(),
        deployment_name: Some("prod-v2".to_string()),
        created_at: jiff::Timestamp::now(),
        updated_at: jiff::Timestamp::now(),
        target_build_id: None,
        ramp_percent: None,
    };
    let html = render_build_routing_page(
        &[policy],
        &[],
        &[],
        &[],
        &[],
        &[],
        false,
        None,
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    assert!(html.contains("test-queue"), "must show queue name");
    assert!(html.contains("abc123"), "must show build_id");
    assert!(html.contains("prod-v2"), "must show deployment name");
}

#[test]
fn render_build_routing_page_shows_reachability() {
    let reach = BuildReachability {
        build_id: "sha-old".to_string(),
        open_executions: 42,
        pending_tasks: 5,
        active_workers: 2,
        stale_workers: 1,
        safe_to_retire: false,
    };
    let html = render_build_routing_page(
        &[],
        &[],
        &[reach],
        &[],
        &[],
        &[],
        false,
        None,
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    assert!(html.contains("sha-old"), "must show build_id");
    assert!(html.contains("42"), "must show open_executions count");
    assert!(
        html.contains("In use"),
        "non-safe build must show In use status"
    );
}

#[test]
fn render_build_routing_page_retire_enabled_when_safe() {
    let reach = BuildReachability {
        build_id: "sha-done".to_string(),
        open_executions: 0,
        pending_tasks: 0,
        active_workers: 0,
        stale_workers: 0,
        safe_to_retire: true,
    };
    let html = render_build_routing_page(
        &[],
        &[],
        &[reach],
        &[],
        &[],
        &[],
        false,
        None,
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    assert!(
        html.contains("Retire"),
        "retire button must appear when safe_to_retire"
    );
    assert!(
        html.contains("Safe to retire"),
        "status must show Safe to retire"
    );
}

#[test]
fn render_build_routing_page_shows_compat_entries() {
    let entry = BuildCompatEntry {
        id: uuid::Uuid::new_v4(),
        build_id: "sha-new".to_string(),
        compatible_with: "sha-old".to_string(),
        declared_at: jiff::Timestamp::now(),
    };
    let html = render_build_routing_page(
        &[],
        &[entry],
        &[],
        &[],
        &[],
        &[],
        false,
        None,
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    assert!(
        html.contains("sha-new"),
        "must show worker build in compat table"
    );
    assert!(
        html.contains("sha-old"),
        "must show compatible_with in compat table"
    );
    assert!(
        html.contains("Revoke"),
        "must show revoke button for each entry"
    );
}

#[test]
fn render_build_routing_page_flash_message_shown() {
    let html = render_build_routing_page(
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
        false,
        Some("Policy updated"),
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    assert!(
        html.contains("Policy updated"),
        "flash message must appear on page"
    );
}

#[test]
fn render_build_routing_page_has_set_policy_form() {
    let html = render_build_routing_page(
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
        false,
        None,
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    assert!(
        html.contains("set-policy"),
        "page must include Set Policy form action"
    );
    assert!(
        html.contains("queue_name"),
        "Set Policy form must include queue_name field"
    );
    assert!(
        html.contains("build_id"),
        "Set Policy form must include build_id field"
    );
}

#[test]
fn render_build_routing_page_has_declare_compat_form() {
    let html = render_build_routing_page(
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
        false,
        None,
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    assert!(
        html.contains("declare-compat"),
        "page must include Declare Compat form action"
    );
    assert!(
        html.contains("compatible_with"),
        "Declare Compat form must include compatible_with field"
    );
}

/// Wayfinder error-path fix — issue #1687's sibling gap on this page.
/// `build_routing_set_policy_ui` and `build_routing_declare_compat_ui`
/// used to redirect on every failure with only a flash message. A
/// rejected submission then redisplayed both forms empty. Both handlers
/// now carry the entered values and an inline error back through the
/// redirect's query params, which `list_build_routing_ui` turns into a
/// `BuildRoutingActionEcho`.
/// A failed submission echoes its operation id into a hidden field, so a
/// retry of the form reuses its ramp id (issue #1814).
#[test]
fn render_build_routing_page_set_policy_keeps_the_operation_id() {
    let id = uuid::Uuid::new_v4();
    let echo = BuildRoutingActionEcho {
        set_policy_operation_id: Some(id.to_string()),
        ..BuildRoutingActionEcho::default()
    };
    let html = render_build_routing_page(&[], &[], &[], &[], &[], &[], false, None, None, &echo)
        .into_string();
    assert!(
        html.contains(&format!(
            r#"type="hidden" name="operation_id" value="{id}""#
        )),
        "the form must carry the echoed operation id: {html}"
    );
}

/// A fresh page gives the form a new, valid operation id.
#[test]
fn render_build_routing_page_set_policy_has_a_fresh_operation_id() {
    let html = render_build_routing_page(
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
        false,
        None,
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    let marker = r#"type="hidden" name="operation_id" value=""#;
    let start = html.find(marker).expect("hidden operation_id field") + marker.len();
    let value = &html[start..start + 36];
    assert!(uuid::Uuid::parse_str(value).is_ok(), "{value}");
}

/// A valid echoed id is kept. A missing or malformed one gets a new id.
#[test]
fn set_policy_operation_id_reuses_only_a_valid_id() {
    let id = uuid::Uuid::new_v4();
    assert_eq!(set_policy_operation_id(Some(&id.to_string())), id);
    assert_ne!(set_policy_operation_id(None), set_policy_operation_id(None));
    assert_ne!(
        set_policy_operation_id(Some("not-a-uuid")),
        set_policy_operation_id(Some("not-a-uuid"))
    );
}

/// A retry of the same form keeps its ramp id. A changed request under
/// the same operation id gets a new one.
#[test]
fn set_policy_ramp_id_depends_on_the_request() {
    let op = uuid::Uuid::new_v4();
    let id = |build: &str, deployment: Option<&str>| {
        set_policy_ramp_id(op, "default", build, deployment)
    };
    assert_eq!(id("sha-1", Some("prod")), id("sha-1", Some("prod")));
    assert_ne!(id("sha-1", Some("prod")), id("sha-1", Some("prod-v2")));
    assert_ne!(id("sha-1", None), id("sha-2", None));
    assert_ne!(
        id("sha-1", None),
        set_policy_ramp_id(uuid::Uuid::new_v4(), "default", "sha-1", None)
    );
}

/// The failure redirect carries the operation id back to the form.
#[test]
fn set_policy_failure_redirect_echoes_the_operation_id() {
    let id = uuid::Uuid::new_v4();
    let url = set_policy_failure_redirect("shard 1: down", "default", "sha-1", "", id);
    assert!(
        url.contains(&format!("&set_policy_operation_id={id}")),
        "{url}"
    );
    assert!(url.contains("set_policy_queue_name=default"), "{url}");
}

#[test]
fn render_build_routing_page_set_policy_error_echoes_entered_values() {
    let echo = BuildRoutingActionEcho {
        set_policy_error: Some("queue_name and build_id must not be empty".to_string()),
        set_policy_queue_name: Some("payment_workflow".to_string()),
        set_policy_build_id: Some(String::new()),
        set_policy_deployment_name: Some("prod-v2".to_string()),
        ..BuildRoutingActionEcho::default()
    };
    let html = render_build_routing_page(&[], &[], &[], &[], &[], &[], false, None, None, &echo)
        .into_string();
    assert!(
        html.contains("queue_name and build_id must not be empty"),
        "Set Policy error must render inline: {html}"
    );
    assert!(
        html.contains(r#"name="queue_name" required placeholder="e.g. default" style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-size:12px" value="payment_workflow""#),
        "Set Policy form must re-fill the entered queue name: {html}"
    );
    assert!(
        html.contains("prod-v2"),
        "Set Policy form must re-fill the entered deployment name: {html}"
    );
    assert!(
        html.contains(r#"p class="field-error" role="alert" tabindex="-1" autofocus"#),
        "Set Policy error must grab focus on load — Codex review on #1715: the \
         action forms sit below the policy/reachability/compat tables, so an \
         unfocused error can be missed below the fold: {html}"
    );
}

#[test]
fn render_build_routing_page_compat_error_echoes_entered_values() {
    let echo = BuildRoutingActionEcho {
        compat_error: Some("build_id and compatible_with must not be empty".to_string()),
        compat_build_id: Some("sha-new123".to_string()),
        compat_compatible_with: Some(String::new()),
        ..BuildRoutingActionEcho::default()
    };
    let html = render_build_routing_page(&[], &[], &[], &[], &[], &[], false, None, None, &echo)
        .into_string();
    assert!(
        html.contains("build_id and compatible_with must not be empty"),
        "Declare Compat error must render inline: {html}"
    );
    assert!(
        html.contains("sha-new123"),
        "Declare Compat form must re-fill the entered build id: {html}"
    );
}

#[test]
fn render_build_routing_page_no_error_leaves_action_forms_blank() {
    let html = render_build_routing_page(
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
        false,
        None,
        None,
        &BuildRoutingActionEcho::default(),
    )
    .into_string();
    assert!(
        !html.contains(r#"class="field-error""#),
        "a fresh page load must not render a stale action-form error: {html}"
    );
}

#[test]
fn render_worker_table_includes_build_id_column() {
    let html = render_worker_table(&[], ShardId::new(0)).into_string();
    assert!(
        html.contains("Build ID"),
        "worker table header must include Build ID column"
    );
    assert!(
        html.contains("Deployment"),
        "worker table header must include Deployment column"
    );
}

#[test]
fn render_worker_filters_includes_build_id_filter() {
    let html = render_worker_filters(
        None,
        "",
        None,
        "",
        None,
        false,
        "",
        None,
        None,
        DEFAULT_PAGE_SIZE,
        "",
        None,
    )
    .into_string();
    assert!(
        html.contains("build_id"),
        "worker filters must include build_id input"
    );
}

#[test]
fn render_worker_filters_shows_inline_errors() {
    let html = render_worker_filters(
        None,
        "zombie",
        Some("Unknown status 'zombie'; expected Active, Draining, or Stopped. Filter not applied."),
        "north",
        Some("Invalid shard 'north'; expected a whole number. Filter not applied."),
        false,
        "True",
        Some("Unknown stale value 'True'; expected 'true' or 'false'. Filter not applied."),
        None,
        DEFAULT_PAGE_SIZE,
        "",
        None,
    )
    .into_string();
    assert!(
        html.contains("field-error") && html.contains("zombie"),
        "status error must render inline: {html}"
    );
    assert!(
        html.contains("north") && html.contains("Invalid shard"),
        "shard error must render inline: {html}"
    );
    assert!(
        html.contains("True"),
        "stale error must render inline: {html}"
    );
}

/// GREEN — the fix under test: the invalid raw value is echoed back as
/// the `<select>`'s selected option. It is not silently reverted to
/// "All". So resubmitting the form unchanged resends the same bad value.
/// The operator sees the same error again rather than it vanishing
/// (#1378).
#[test]
fn render_worker_filters_echoes_invalid_raw_value_as_selected_option() {
    let html = render_worker_filters(
        None,
        "zombie",
        Some("Unknown status 'zombie'; expected Active, Draining, or Stopped. Filter not applied."),
        "",
        None,
        false,
        "",
        None,
        None,
        DEFAULT_PAGE_SIZE,
        "",
        None,
    )
    .into_string();
    assert!(
        html.contains("option value=\"zombie\" selected"),
        "the invalid status must be echoed back as the selected option: {html}"
    );
}

/// GREEN, the fix under test: the Workers page's "Per page" field is
/// a text control. This matches the Workflows page's own fix
/// (#1540). A `type="number"` input sanitizes an invalid
/// value to blank at render time. The operator could then never see
/// or correct their own bad input, even though the HTML source
/// already carried it.
#[test]
fn worker_per_page_input_is_a_text_control_that_can_hold_invalid_text() {
    let html = render_worker_filters(
        None,
        "",
        None,
        "",
        None,
        false,
        "",
        None,
        None,
        DEFAULT_PAGE_SIZE,
        "not-a-number",
        Some("Invalid limit 'not-a-number'; expected a whole number. Showing 50 per page."),
    )
    .into_string();
    assert!(
        html.contains(r#"input type="text" inputmode="numeric" pattern="[0-9]*" name="limit""#),
        "the Per page field must be a text control, not type=\"number\": {html}"
    );
    assert!(
        html.contains("value=\"not-a-number\""),
        "the operator's invalid input must be preserved: {html}"
    );
    assert!(
        html.contains("field-error") && html.contains("not-a-number"),
        "the limit error must render inline: {html}"
    );
}

/// GREEN — the fix under test: an invalid `page` value renders a
/// `field-error` above the pagination controls. Those controls have no
/// backing form field of their own, matching the Workflows page's
/// `render_pagination`.
#[test]
fn render_worker_pagination_shows_page_error() {
    let html = render_worker_pagination(
        0,
        DEFAULT_PAGE_SIZE,
        "",
        false,
        "",
        "",
        "",
        None,
        Some("Invalid page 'nope'; expected a whole number. Showing page 1."),
    )
    .into_string();
    assert!(
        html.contains("field-error") && html.contains("Invalid page 'nope'"),
        "the page error must render inline: {html}"
    );
}

#[test]
fn parse_worker_status_filter_accepts_known_values_case_insensitively() {
    assert_eq!(
        parse_worker_status_filter(Some("Active")),
        (Some("Active"), "Active".to_string(), None)
    );
    assert_eq!(
        parse_worker_status_filter(Some("draining")),
        (Some("Draining"), "draining".to_string(), None)
    );
    assert_eq!(
        parse_worker_status_filter(Some("STOPPED")),
        (Some("Stopped"), "STOPPED".to_string(), None)
    );
}

/// GREEN — the fix under test: an unrecognized status no longer aborts
/// `list_workers_ui`. It degrades to "filter not applied" (parsed is
/// `None`). It carries the raw text and a recovery message, so the page
/// can redisplay the form inline instead of discarding it. This is the
/// same contract as `parse_started_bound` on the Workflows page (#1333).
/// Before this change, `parse_worker_ui_filters` `?`-propagated a bare
/// `AutumnError::bad_request_msg` here. That aborted the whole
/// `/workers` response before the filter form, or the `build_id`/`shard`
/// filters the operator had already typed, was ever rendered. See the
/// RED baseline in
/// `tests/ui_integration.rs::ui_workers_unknown_status_value_redisplays_form_instead_of_aborting_page`.
#[test]
fn parse_worker_status_filter_rejects_unknown_value_without_erroring() {
    let (parsed, raw, error) = parse_worker_status_filter(Some("zombie"));
    assert_eq!(parsed, None, "an invalid status must not be applied");
    assert_eq!(
        raw, "zombie",
        "the operator's exact raw input is echoed back"
    );
    let error = error.expect("an invalid status must carry a redisplayable error");
    assert!(
        error.contains("zombie") && error.contains("Active"),
        "error names the bad value and a valid option: {error}"
    );
}

#[test]
fn parse_worker_status_filter_blank_or_missing_is_not_an_error() {
    assert_eq!(
        parse_worker_status_filter(None),
        (None, String::new(), None)
    );
    assert_eq!(
        parse_worker_status_filter(Some("   ")),
        (None, String::new(), None)
    );
}

#[test]
fn parse_worker_stale_filter_accepts_true_and_false() {
    assert_eq!(
        parse_worker_stale_filter(Some("true")),
        (true, "true".to_string(), None)
    );
    assert_eq!(
        parse_worker_stale_filter(Some("false")),
        (false, "false".to_string(), None)
    );
}

/// Same fix, applied to the `stale` field: an unrecognized value no
/// longer `?`-aborts the page. An example is the very plausible `True`,
/// since matching is case-sensitive by design (see the field's existing
/// semantics).
#[test]
fn parse_worker_stale_filter_rejects_unknown_value_without_erroring() {
    let (parsed, raw, error) = parse_worker_stale_filter(Some("True"));
    assert!(!parsed, "an invalid stale value must not be applied");
    assert_eq!(raw, "True", "the operator's exact raw input is echoed back");
    let error = error.expect("an invalid stale value must carry a redisplayable error");
    assert!(
        error.contains("True") && error.contains("true"),
        "error names the bad value and the expected values: {error}"
    );
}

#[test]
fn parse_worker_stale_filter_blank_or_missing_is_not_an_error() {
    assert_eq!(
        parse_worker_stale_filter(None),
        (false, String::new(), None)
    );
    assert_eq!(
        parse_worker_stale_filter(Some("   ")),
        (false, String::new(), None)
    );
}

#[test]
fn build_worker_query_string_includes_build_id() {
    let q = build_worker_query_string(DEFAULT_PAGE_SIZE, "", "", "", "", Some("abc123"));
    assert!(
        q.contains("build_id=abc123"),
        "query string must include build_id"
    );
}

// ── Issue #957 — DAG run graph rendering (consumes dag_graph::build_run_graph) ──
// `DagNodeStatus`/`DagRunNode`/`build_run_graph` come in via `super::*`
// (the module-level `use crate::dag_graph::…`); only `DagNodeKind` is
// test-only.

use crate::dag_graph::DagNodeKind;

const ALL_DAG_NODE_STATUSES: [DagNodeStatus; 8] = [
    DagNodeStatus::Succeeded,
    DagNodeStatus::Failed,
    DagNodeStatus::TimedOut,
    DagNodeStatus::Cancelled,
    DagNodeStatus::Running,
    DagNodeStatus::Pending,
    DagNodeStatus::Skipped,
    DagNodeStatus::Waiting,
];

fn dag_run_node(name: &str, status: DagNodeStatus, depends_on: Vec<String>) -> DagRunNode {
    DagRunNode {
        node_name: name.to_string(),
        kind: DagNodeKind::Activity,
        status,
        depends_on,
        started_at: None,
        finished_at: None,
        attempts: 0,
        error_type: None,
        error: None,
    }
}

// P1
#[test]
fn dag_node_status_fill_covers_all_eight_variants() {
    let fills: Vec<&str> = ALL_DAG_NODE_STATUSES
        .iter()
        .map(|s| dag_node_status_fill(*s))
        .collect();
    for fill in &fills {
        assert!(
            fill.starts_with('#') && fill.len() >= 4,
            "fill must be a non-empty hex colour: {fill:?}"
        );
    }
    let unique: std::collections::HashSet<&&str> = fills.iter().collect();
    assert_eq!(
        unique.len(),
        8,
        "each status must have a distinct fill: {fills:?}"
    );
}

// P2
#[test]
fn dag_node_status_icon_distinguishes_without_color() {
    let icons: Vec<&str> = ALL_DAG_NODE_STATUSES
        .iter()
        .map(|s| dag_node_status_icon(*s))
        .collect();
    for icon in &icons {
        assert!(!icon.is_empty(), "icon must be non-empty");
    }
    let unique: std::collections::HashSet<&&str> = icons.iter().collect();
    assert_eq!(
        unique.len(),
        8,
        "each status must have a distinct glyph: {icons:?}"
    );
}

// P3
#[test]
fn dag_node_status_label_all_variants() {
    assert_eq!(dag_node_status_label(DagNodeStatus::TimedOut), "Timed out");
    assert_eq!(dag_node_status_label(DagNodeStatus::Waiting), "Waiting");
    assert_eq!(dag_node_status_label(DagNodeStatus::Pending), "Pending");
    assert_eq!(dag_node_status_label(DagNodeStatus::Skipped), "Skipped");
    let labels: Vec<&str> = ALL_DAG_NODE_STATUSES
        .iter()
        .map(|s| dag_node_status_label(*s))
        .collect();
    for label in &labels {
        assert!(!label.is_empty(), "label must be non-empty");
    }
    let unique: std::collections::HashSet<&&str> = labels.iter().collect();
    assert_eq!(
        unique.len(),
        8,
        "each status must have a distinct label: {labels:?}"
    );
}

// P4
#[test]
fn node_retry_offered_matrix() {
    // Terminal-failed run + attempted-not-succeeded node → offer retry.
    assert!(node_retry_offered("FAILED", DagNodeStatus::Failed));
    assert!(node_retry_offered("FAILED", DagNodeStatus::TimedOut));
    assert!(node_retry_offered("FAILED", DagNodeStatus::Cancelled));
    assert!(node_retry_offered("CANCELLED", DagNodeStatus::Failed));
    assert!(node_retry_offered("TIMED_OUT", DagNodeStatus::Failed));
    // Run not terminal-eligible → never offer.
    assert!(!node_retry_offered("COMPLETED", DagNodeStatus::Failed));
    assert!(!node_retry_offered("RUNNING", DagNodeStatus::Failed));
    // Node not a retry candidate → never offer.
    assert!(!node_retry_offered("FAILED", DagNodeStatus::Succeeded));
    assert!(!node_retry_offered("FAILED", DagNodeStatus::Pending));
    assert!(!node_retry_offered("FAILED", DagNodeStatus::Skipped));
    assert!(!node_retry_offered("FAILED", DagNodeStatus::Waiting));
    assert!(!node_retry_offered("FAILED", DagNodeStatus::Running));
}

// P5
#[test]
fn build_graph_layout_columns_by_level() {
    // 3-level linear chain → 3 monotonically increasing x-columns.
    let layout = build_graph_layout(&[vec![0], vec![1], vec![2]], 3);
    assert_eq!(layout.pos.len(), 3);
    assert!(layout.pos[0].0 < layout.pos[1].0);
    assert!(layout.pos[1].0 < layout.pos[2].0);

    // Fan-out level → same column x, distinct rows y.
    let layout2 = build_graph_layout(&[vec![0], vec![1, 2], vec![3]], 4);
    assert!(
        (layout2.pos[1].0 - layout2.pos[2].0).abs() < f64::EPSILON,
        "same-level nodes share a column x"
    );
    assert!(
        (layout2.pos[1].1 - layout2.pos[2].1).abs() > f64::EPSILON,
        "same-level nodes occupy distinct rows"
    );
    assert!(layout2.width > 0.0 && layout2.height > 0.0);
}

// P6
#[test]
fn build_graph_layout_is_deterministic() {
    let a = build_graph_layout(&[vec![0], vec![1, 2], vec![3]], 4);
    let b = build_graph_layout(&[vec![0], vec![1, 2], vec![3]], 4);
    assert_eq!(a.pos, b.pos);
    assert!((a.width - b.width).abs() < f64::EPSILON);
    assert!((a.height - b.height).abs() < f64::EPSILON);
}

// P7
#[test]
fn render_dag_run_graph_svg_contains_nodes_edges_fills() {
    let nodes = vec![
        dag_run_node("step_a", DagNodeStatus::Succeeded, vec![]),
        dag_run_node("step_b", DagNodeStatus::Failed, vec!["step_a".to_string()]),
    ];
    let levels = vec![vec![0], vec![1]];
    let upstreams = vec![vec![], vec![0]];
    let svg = render_dag_run_graph_svg(&nodes, &levels, &upstreams, None, uuid::Uuid::nil())
        .into_string();

    assert!(svg.contains("<svg"), "must be an inline svg");
    assert!(svg.contains("step_a"));
    assert!(svg.contains("step_b"));
    assert!(svg.contains(dag_node_status_fill(DagNodeStatus::Succeeded)));
    assert!(svg.contains(dag_node_status_fill(DagNodeStatus::Failed)));
    assert!(svg.contains("<line"), "edges rendered as <line>");
    assert!(svg.contains("<a "), "each node is a click-through link");
    assert!(svg.contains("?run="), "node links carry the run id");
    assert!(svg.contains("node=0"));
    assert!(svg.contains("node=1"));
}

// P8
#[test]
fn render_dag_run_graph_svg_escapes_node_names() {
    let nodes = vec![dag_run_node("<b>evil</b>", DagNodeStatus::Failed, vec![])];
    let svg = render_dag_run_graph_svg(&nodes, &[vec![0]], &[vec![]], None, uuid::Uuid::nil())
        .into_string();
    assert!(
        !svg.contains("<b>evil</b>"),
        "a markup-char node name must be escaped, not injected: {svg}"
    );
    assert!(svg.contains("&lt;b&gt;evil"), "escaped form present");
}

// P8b, accessibility: the per-status glyph is embedded in the rendered node SVG, not just
// returned by the helper. Dropping the icon from the render fails this
// test. #957 AC: distinguishable without colour alone.
#[test]
fn render_dag_run_graph_svg_embeds_status_icon_glyphs() {
    let nodes = vec![
        dag_run_node("step_ok", DagNodeStatus::Succeeded, vec![]),
        dag_run_node(
            "step_bad",
            DagNodeStatus::Failed,
            vec!["step_ok".to_string()],
        ),
    ];
    let svg = render_dag_run_graph_svg(
        &nodes,
        &[vec![0], vec![1]],
        &[vec![], vec![0]],
        None,
        uuid::Uuid::nil(),
    )
    .into_string();
    // The glyph rides on the node label text `(icon) " " (name)`.
    assert!(
        svg.contains(&format!(
            "{} step_ok",
            dag_node_status_icon(DagNodeStatus::Succeeded)
        )),
        "succeeded node label carries its icon glyph: {svg}"
    );
    assert!(
        svg.contains(&format!(
            "{} step_bad",
            dag_node_status_icon(DagNodeStatus::Failed)
        )),
        "failed node label carries its icon glyph: {svg}"
    );
}

// P9
#[test]
fn render_dag_node_panel_failed_shows_error_and_retry_link() {
    let mut node = dag_run_node("step_b", DagNodeStatus::Failed, vec!["step_a".to_string()]);
    node.attempts = 2;
    node.error_type = Some("S3Error".to_string());
    node.error = Some("transient S3 500".to_string());
    let panel = render_dag_node_panel(&node, 1, "FAILED", "graph_linear_dag", uuid::Uuid::nil())
        .into_string();

    assert!(panel.contains("S3Error"));
    assert!(panel.contains("transient S3 500"));
    assert!(panel.contains("/retry"), "retry link present: {panel}");
    assert!(
        panel.contains("from_node=step_b"),
        "retry link names the source node: {panel}"
    );
}

// P10
#[test]
fn render_dag_node_panel_no_retry_when_not_offered() {
    // Succeeded node on a FAILED run → no retry.
    let ok_node = dag_run_node("step_a", DagNodeStatus::Succeeded, vec![]);
    let ok_panel =
        render_dag_node_panel(&ok_node, 0, "FAILED", "d", uuid::Uuid::nil()).into_string();
    assert!(!ok_panel.contains("/retry"));

    // Failed node on a RUNNING run → no retry.
    let live_node = dag_run_node("step_a", DagNodeStatus::Failed, vec![]);
    let live_panel =
        render_dag_node_panel(&live_node, 0, "RUNNING", "d", uuid::Uuid::nil()).into_string();
    assert!(!live_panel.contains("/retry"));
}

// P11
#[test]
fn render_dag_node_panel_pending_vs_skipped_distinct() {
    let pending = dag_run_node("n", DagNodeStatus::Pending, vec![]);
    let skipped = dag_run_node("n", DagNodeStatus::Skipped, vec![]);
    let pending_panel =
        render_dag_node_panel(&pending, 0, "RUNNING", "d", uuid::Uuid::nil()).into_string();
    let skipped_panel =
        render_dag_node_panel(&skipped, 0, "COMPLETED", "d", uuid::Uuid::nil()).into_string();
    assert!(pending_panel.contains(dag_node_status_label(DagNodeStatus::Pending)));
    assert!(skipped_panel.contains(dag_node_status_label(DagNodeStatus::Skipped)));
    assert_ne!(
        dag_node_status_label(DagNodeStatus::Pending),
        dag_node_status_label(DagNodeStatus::Skipped)
    );
}

// P12
#[test]
fn dag_retry_success_flash_names_new_run() {
    let flash = dag_retry_success_flash("new-run-abc-123");
    assert!(
        flash.contains("new-run-abc-123"),
        "success flash must name the new run id: {flash}"
    );
}

// Issue #957: a successful fork opens the NEW run.
#[test]
fn dag_retry_commit_redirect_opens_new_run_on_success() {
    let plan = DagRetryResponse {
        dry_run: false,
        dag_name: "graph_linear".to_string(),
        source_run_exec_id: "source-run".to_string(),
        reset_to_event_id: 3,
        nodes_to_re_execute: vec!["step_b".to_string()],
        nodes_carried_over: vec!["step_a".to_string()],
        new_run_exec_id: Some("forked-run-xyz".to_string()),
        events_carried_over: Some(2),
    };
    let (target, flash) = dag_retry_commit_redirect(Ok(plan), "source-run");
    assert_eq!(target, "forked-run-xyz", "success must open the new run");
    assert!(
        flash.contains("forked-run-xyz"),
        "success flash must name the new run: {flash}"
    );
    assert!(
        !flash.contains("Retry failed"),
        "success must not use the failure message: {flash}"
    );
}

// Issue #957: AuditFailed is a PARTIAL SUCCESS. The fork committed, so
// redirect to the NEW run with a distinct warning. Never show the hard
// "Retry failed" pointing back at the source, which would hide the run
// that actually started.
#[test]
fn dag_retry_commit_redirect_surfaces_new_run_on_audit_failure() {
    let failure = DagRetryFailure::AuditFailed {
        message: "audit insert failed: boom".to_string(),
        new_exec_id: "forked-run-xyz".to_string(),
    };
    let (target, flash) = dag_retry_commit_redirect(Err(failure), "source-run");
    assert_eq!(
        target, "forked-run-xyz",
        "audit failure must still open the NEW forked run, not the source"
    );
    assert_ne!(
        target, "source-run",
        "audit failure must not redirect back to the source run"
    );
    assert!(
        flash.contains("forked-run-xyz"),
        "warning flash must name the new run so the operator can find it: {flash}"
    );
    assert!(
        !flash.contains("Retry failed"),
        "audit failure is a partial success and must NOT use the hard failure message: {flash}"
    );
    assert!(
        flash.contains("audit record"),
        "warning flash must call out the missing audit record: {flash}"
    );
}

// Issue #957: a genuine failure (400/404/409) redirects back
// to the SOURCE run with the hard "Retry failed" message.
#[test]
fn dag_retry_commit_redirect_opens_source_run_on_real_failure() {
    let failure = DagRetryFailure::StateConflict("DAG run succeeded".to_string());
    let (target, flash) = dag_retry_commit_redirect(Err(failure), "source-run");
    assert_eq!(
        target, "source-run",
        "a real failure must redirect back to the source run"
    );
    assert!(
        flash.contains("Retry failed"),
        "a real failure must use the hard failure message: {flash}"
    );
}

// Issue #1723 fix: a submitted reason and a commit-failure message must
// both reach the redisplayed confirm page. They replace the
// auto-generated default reason and the earlier no-error state.
#[test]
fn render_dag_retry_confirm_echoes_submitted_reason_and_commit_error() {
    let plan = DagRetryResponse {
        dry_run: true,
        dag_name: "graph_linear".to_string(),
        source_run_exec_id: "source-run".to_string(),
        reset_to_event_id: 3,
        nodes_to_re_execute: vec!["step_b".to_string()],
        nodes_carried_over: vec![],
        new_run_exec_id: None,
        events_carried_over: None,
    };
    let markup = render_dag_retry_confirm(
        "graph_linear",
        "source-run",
        "step_b",
        "retrying after upstream API fix, ticket JIRA-4521",
        Some("DAG run succeeded"),
        Ok(plan),
    )
    .into_string();
    assert!(
        markup.contains("retrying after upstream API fix, ticket JIRA-4521"),
        "the operator's submitted reason must survive a redisplay: {markup}"
    );
    assert!(
        !markup.contains("retry from node step_b via Vantage"),
        "the auto-generated default reason must not silently replace the \
         operator's own submission: {markup}"
    );
    assert!(
        markup.contains("DAG run succeeded"),
        "the commit failure must be shown inline on the redisplayed \
         form, not only in a since-vanished redirect flash: {markup}"
    );
}

// The plain first-visit GET has nothing to echo: no commit has happened
// yet. So no error renders, and the textarea carries the auto-generated
// default reason unchanged.
#[test]
fn render_dag_retry_confirm_shows_no_error_when_nothing_failed_yet() {
    let plan = DagRetryResponse {
        dry_run: true,
        dag_name: "graph_linear".to_string(),
        source_run_exec_id: "source-run".to_string(),
        reset_to_event_id: 3,
        nodes_to_re_execute: vec!["step_b".to_string()],
        nodes_carried_over: vec![],
        new_run_exec_id: None,
        events_carried_over: None,
    };
    let markup = render_dag_retry_confirm(
        "graph_linear",
        "source-run",
        "step_b",
        "retry from node step_b via Vantage",
        None,
        Ok(plan),
    )
    .into_string();
    // Not `!markup.contains("field-error")`: that substring also
    // appears in the page's shared, always-embedded stylesheet
    // (`.field-error{...}`). So it is true on every page, regardless of
    // whether the error span itself renders. `role="alert"` only ever
    // appears on that span.
    assert!(
        !markup.contains(r#"role="alert""#),
        "a first-visit confirm page must show no error banner: {markup}"
    );
}

// Issue #1723: the confirm page's caller re-runs the dry
// run for a current node list on a commit failure. That refreshed dry
// run can itself fail. That is exactly the race this fix targets, where a
// competing retry has already sealed the source run. The `Err` branch
// must still preserve the operator's submitted reason in that case,
// not just on the `Ok` branch covered by the sibling test above.
#[test]
fn render_dag_retry_confirm_preserves_reason_when_the_refreshed_dry_run_also_fails() {
    let failure = DagRetryFailure::StateConflict("DAG run terminated".to_string());
    let markup = render_dag_retry_confirm(
        "graph_linear",
        "source-run",
        "step_b",
        "retrying after upstream API fix, ticket JIRA-4521",
        Some("DAG run terminated"),
        Err(failure),
    )
    .into_string();
    assert!(
        markup.contains("retrying after upstream API fix, ticket JIRA-4521"),
        "the operator's submitted reason must survive even when the \
         redisplay's own fresh dry run also fails: {markup}"
    );
}

// Issue #1723: the banner shows the *refreshed* dry run's
// own failure, which is not necessarily what the operator's actual
// commit attempt failed with. When the two diagnoses differ, both must
// reach the operator, not just the redisplay's own fresh failure.
#[test]
fn render_dag_retry_confirm_shows_original_commit_error_when_it_differs_from_the_refreshed_dry_run()
{
    let refreshed_failure =
        DagRetryFailure::StateConflict("DAG run terminated by a competing retry".to_string());
    let markup = render_dag_retry_confirm(
        "graph_linear",
        "source-run",
        "step_b",
        "retrying after upstream API fix, ticket JIRA-4521",
        Some("node step_b already retried by another operator"),
        Err(refreshed_failure),
    )
    .into_string();
    assert!(
        markup.contains("DAG run terminated by a competing retry"),
        "the refreshed dry run's own failure must still show: {markup}"
    );
    assert!(
        markup.contains("node step_b already retried by another operator"),
        "a diverging original commit failure must not be silently \
         dropped in favour of the refreshed dry run's own message: \
         {markup}"
    );
}

// The plain first-visit `GET` failure (no prior submission) must not
// claim to be preserving a reason that was never the operator's own.
#[test]
fn render_dag_retry_confirm_shows_no_preserved_reason_on_first_visit_dry_run_failure() {
    let failure = DagRetryFailure::StateConflict("DAG run succeeded".to_string());
    let markup = render_dag_retry_confirm(
        "graph_linear",
        "source-run",
        "step_b",
        "retry from node step_b via Vantage",
        None,
        Err(failure),
    )
    .into_string();
    assert!(
        !markup.contains("Your submitted reason"),
        "a first-visit dry-run failure has nothing to preserve: {markup}"
    );
}

#[test]
fn dag_detail_relative_url_builds_back_link_and_flash() {
    assert_eq!(
        dag_detail_relative_url("graph_linear", "run-1", None),
        "../../../graph_linear?run=run-1"
    );
    assert_eq!(
        dag_detail_relative_url("graph_linear", "run-2", Some("done")),
        "../../../graph_linear?run=run-2&flash=done"
    );
    // A `run` value can carry reserved chars, e.g. a raw path segment that
    // failed to parse as an exec id on the retry-commit Err branch. It must
    // be percent-encoded, like `dag_name`, so it cannot alter the redirect
    // URL's query/fragment semantics.
    assert_eq!(
        dag_detail_relative_url("graph_linear", "run#x&y?z", None),
        "../../../graph_linear?run=run%23x%26y%3Fz"
    );
}

// ── Issue #960 — execution timeline / Gantt view ───────────────────────
//
// Pure render/geometry unit tests (run without Docker). The Gantt consumes
// the shipped `autumn_harvest::derive_timeline` output plus the execution
// row's pause/ND-block columns — it never forks history-derivation.

use autumn_harvest::{SlowestStep, StepKind, StepOutcome, Timeline, TimelineRollup, TimelineStep};

const ALL_STEP_OUTCOMES: [StepOutcome; 6] = [
    StepOutcome::Completed,
    StepOutcome::Failed,
    StepOutcome::TimedOut,
    StepOutcome::Cancelled,
    StepOutcome::Fired,
    StepOutcome::Pending,
];

const ALL_STEP_KINDS: [StepKind; 6] = [
    StepKind::Activity,
    StepKind::LocalActivity,
    StepKind::Timer,
    StepKind::ChildWorkflow,
    StepKind::SignalWait,
    StepKind::SideEffect,
];

fn tl_base() -> Timestamp {
    "2026-07-15T12:00:00Z".parse::<Timestamp>().unwrap()
}

#[allow(clippy::too_many_arguments)]
fn tl_step(
    kind: StepKind,
    name: Option<&str>,
    sched_off_ms: i64,
    end_off_ms: Option<i64>,
    wait_ms: Option<i64>,
    exec_ms: Option<i64>,
    outcome: StepOutcome,
    attempt: Option<i32>,
) -> TimelineStep {
    let base = tl_base();
    let scheduled_at = base + jiff::SignedDuration::from_millis(sched_off_ms);
    let ended_at = end_off_ms.map(|o| base + jiff::SignedDuration::from_millis(o));
    let total_ms = end_off_ms.map_or(0, |e| (e - sched_off_ms).max(0));
    TimelineStep {
        step_kind: kind,
        name: name.map(ToString::to_string),
        scheduled_at,
        ended_at,
        total_ms,
        wait_ms,
        exec_ms,
        outcome,
        attempt,
    }
}

fn tl_rollup(slowest: Option<SlowestStep>) -> TimelineRollup {
    TimelineRollup {
        total_wall_clock_ms: 12_000,
        busy_ms: 8_000,
        wait_ms: 3_000,
        slowest_step: slowest,
        step_count_by_kind: std::collections::BTreeMap::new(),
    }
}

fn tl_timeline(steps: Vec<TimelineStep>, slowest: Option<SlowestStep>) -> Timeline {
    Timeline {
        exec_id: "exec-1".to_string(),
        workflow_id: "wf-1".to_string(),
        workflow_name: "order_flow".to_string(),
        state: "RUNNING".to_string(),
        steps,
        rollup: tl_rollup(slowest),
    }
}

// Q1
#[test]
fn step_outcome_fill_and_label_all_variants() {
    let fills: Vec<&str> = ALL_STEP_OUTCOMES
        .iter()
        .map(|o| step_outcome_fill(*o))
        .collect();
    for fill in &fills {
        assert!(
            fill.starts_with('#') && fill.len() >= 4,
            "outcome fill must be non-empty hex: {fill:?}"
        );
    }
    let unique: std::collections::HashSet<&&str> = fills.iter().collect();
    assert_eq!(
        unique.len(),
        6,
        "each outcome has a distinct fill: {fills:?}"
    );

    let labels: Vec<&str> = ALL_STEP_OUTCOMES
        .iter()
        .map(|o| step_outcome_label(*o))
        .collect();
    let unique_labels: std::collections::HashSet<&&str> = labels.iter().collect();
    assert_eq!(unique_labels.len(), 6, "distinct labels: {labels:?}");
    assert!(labels.iter().all(|l| !l.is_empty()));
}

// Q2
#[test]
fn timeline_lanes_fixed_order_and_labels() {
    // Fixed lane order, matching the AC's step_kind list.
    assert_eq!(
        TIMELINE_LANES,
        [
            StepKind::Activity,
            StepKind::LocalActivity,
            StepKind::ChildWorkflow,
            StepKind::Timer,
            StepKind::SignalWait,
            StepKind::SideEffect,
        ]
    );
    let labels: Vec<&str> = ALL_STEP_KINDS
        .iter()
        .map(|k| step_kind_lane_label(*k))
        .collect();
    let unique: std::collections::HashSet<&&str> = labels.iter().collect();
    assert_eq!(unique.len(), 6, "distinct lane labels: {labels:?}");
    assert!(labels.iter().all(|l| !l.is_empty()));
}

// Q3
#[test]
fn x_scale_maps_endpoints() {
    assert!((x_scale(0, 1000, 800.0) - 0.0).abs() < f64::EPSILON);
    assert!((x_scale(1000, 1000, 800.0) - 800.0).abs() < f64::EPSILON);
    assert!((x_scale(500, 1000, 800.0) - 400.0).abs() < f64::EPSILON);
}

// Q4
#[test]
fn x_scale_zero_duration_guard() {
    // span_ms == 0 must not divide by zero / NaN / panic.
    let a = x_scale(0, 0, 800.0);
    let b = x_scale(5, 0, 800.0);
    assert!(a.is_finite() && b.is_finite(), "no NaN/inf on zero span");
    // Clamped inside the axis regardless.
    assert!((0.0..=800.0).contains(&x_scale(9_000, 1_000, 800.0)));
    assert!((0.0..=800.0).contains(&x_scale(-9_000, 1_000, 800.0)));
}

// Q5a
#[test]
fn span_segments_split_when_both_present() {
    let step = tl_step(
        StepKind::Activity,
        Some("charge"),
        0,
        Some(1000),
        Some(300),
        Some(700),
        StepOutcome::Completed,
        Some(1),
    );
    let segs = span_segments(&step);
    assert_eq!(segs.len(), 2);
    assert_eq!(segs[0], (SegKind::Wait, 300));
    assert_eq!(segs[1], (SegKind::Exec, 700));
    assert_eq!(segs.iter().map(|(_, ms)| *ms).sum::<i64>(), 1000);
}

// Q5b
#[test]
fn span_segments_single_when_absent() {
    // No split recorded → one undivided Whole segment (never fabricated).
    let child = tl_step(
        StepKind::ChildWorkflow,
        Some("sub"),
        0,
        Some(500),
        None,
        None,
        StepOutcome::Completed,
        None,
    );
    assert_eq!(span_segments(&child), vec![(SegKind::Whole, 500)]);

    // Only one of wait/exec present → still a single Whole span.
    let half = tl_step(
        StepKind::Activity,
        Some("a"),
        0,
        Some(400),
        Some(100),
        None,
        StepOutcome::Completed,
        Some(1),
    );
    assert_eq!(span_segments(&half), vec![(SegKind::Whole, 400)]);
}

// Q6
#[test]
fn format_ms_units() {
    assert!(format_ms(0).contains("ms"));
    assert!(format_ms(500).contains("ms"));
    assert!(format_ms(1500).contains('s') && !format_ms(1500).contains("ms"));
    let long = format_ms(90_000);
    assert!(long.contains('m') && long.contains('s'), "minutes: {long}");
}

// Q7
#[test]
fn render_timeline_gantt_lanes_and_spans() {
    let steps = vec![
        tl_step(
            StepKind::Activity,
            Some("charge"),
            0,
            Some(1000),
            Some(300),
            Some(700),
            StepOutcome::Completed,
            Some(1),
        ),
        tl_step(
            StepKind::Timer,
            Some("wait_24h"),
            1000,
            Some(2000),
            None,
            None,
            StepOutcome::Fired,
            None,
        ),
        tl_step(
            StepKind::ChildWorkflow,
            Some("fulfill"),
            2000,
            Some(3000),
            None,
            None,
            StepOutcome::Completed,
            None,
        ),
        tl_step(
            StepKind::SignalWait,
            Some("approve"),
            3000,
            Some(4000),
            None,
            None,
            StepOutcome::Completed,
            None,
        ),
    ];
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at = Some(tl_base() + jiff::SignedDuration::from_millis(4000));
    exec.state = "COMPLETED".to_string();
    let timeline = tl_timeline(steps, None);
    let html = render_timeline_gantt(&timeline, &exec, tl_base()).into_string();

    assert!(html.contains("<svg"), "inline svg present");
    // A lane label per present kind.
    assert!(html.contains(step_kind_lane_label(StepKind::Activity)));
    assert!(html.contains(step_kind_lane_label(StepKind::Timer)));
    assert!(html.contains(step_kind_lane_label(StepKind::ChildWorkflow)));
    assert!(html.contains(step_kind_lane_label(StepKind::SignalWait)));
    // A span per step (by name).
    assert!(html.contains("charge"));
    assert!(html.contains("wait_24h"));
    assert!(html.contains("fulfill"));
    assert!(html.contains("approve"));
    // Outcome fills present.
    assert!(html.contains(step_outcome_fill(StepOutcome::Completed)));
    assert!(html.contains(step_outcome_fill(StepOutcome::Fired)));
}

// Issue #960: the timeline page's "Back to execution" control and
// the current-details card must both resolve to the execution-detail route
// `{api_base}/workflows/{id}`, NOT `{api_base}/workflows/{id}/{id}`. Both
// come from the api base (`../../workflows/{id}`), like the page's own
// `base_href = "../../"` nav. A bare `../{id}` relies on `..` stripping
// exactly the `timeline` segment.
#[test]
fn timeline_nav_links_point_at_execution_detail_route() {
    let steps = vec![tl_step(
        StepKind::Activity,
        Some("charge"),
        0,
        Some(1000),
        Some(300),
        Some(700),
        StepOutcome::Completed,
        Some(1),
    )];
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at = Some(tl_base() + jiff::SignedDuration::from_millis(1000));
    // Non-empty current_details makes the "what is it blocked on?" card render.
    exec.current_details = Some("charging card".to_string());
    let timeline = tl_timeline(steps, None); // Timeline::exec_id == "exec-1"
    let html = render_timeline_body(&timeline, &exec, tl_base()).into_string();

    // Both nav links (back control + current-details card) resolve to the
    // execution-detail route via the same api-base-relative href.
    let want = r#"href="../../workflows/exec-1""#;
    assert_eq!(
        html.matches(want).count(),
        2,
        "both the back link and the current-details card must use {want:?}: {html}"
    );
    assert!(
        html.contains(" Back to execution"),
        "back control present: {html}"
    );
    assert!(
        html.contains("what is it blocked on?"),
        "current-details card link present: {html}"
    );

    // The old bare-`..` form (which relied on `..` stripping exactly the
    // `timeline` segment) must be gone. The href must NEVER produce the
    // doubled `/{id}/{id}` execution segment.
    assert!(
        !html.contains(r#"href="../exec-1""#),
        "must not use the fragile bare `../{{id}}` form: {html}"
    );
    assert!(
        !html.contains("workflows/exec-1/exec-1"),
        "href must not resolve to a doubled execution segment: {html}"
    );
}

// Q8
#[test]
fn render_timeline_gantt_split_only_when_present() {
    let split = tl_step(
        StepKind::Activity,
        Some("charge"),
        0,
        Some(1000),
        Some(300),
        Some(700),
        StepOutcome::Completed,
        Some(1),
    );
    let whole = tl_step(
        StepKind::ChildWorkflow,
        Some("sub"),
        1000,
        Some(1500),
        None,
        None,
        StepOutcome::Completed,
        None,
    );
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at = Some(tl_base() + jiff::SignedDuration::from_millis(1500));
    let timeline = tl_timeline(vec![split, whole], None);
    let html = render_timeline_gantt(&timeline, &exec, tl_base()).into_string();
    // Split activity → both wait and exec segment classes.
    assert!(
        html.contains("gantt-seg-wait"),
        "wait segment rendered: {html}"
    );
    assert!(html.contains("gantt-seg-exec"), "exec segment rendered");
    // Un-split child → the undivided whole class.
    assert!(html.contains("gantt-seg-whole"), "whole span rendered");
}

// Q9
#[test]
fn render_timeline_gantt_open_span_to_now() {
    // In-flight step: ended_at = None, outcome Pending → open-ended span.
    let pending = tl_step(
        StepKind::Activity,
        Some("running"),
        0,
        None,
        None,
        None,
        StepOutcome::Pending,
        Some(1),
    );
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at = None;
    exec.state = "RUNNING".to_string();
    let timeline = tl_timeline(vec![pending], None);
    let now = tl_base() + jiff::SignedDuration::from_millis(5000);
    let html = render_timeline_gantt(&timeline, &exec, now).into_string();
    assert!(html.contains("gantt-span-open"), "open span styled: {html}");
    // Regression: an open step (total_ms == 0 in the fixture) must still render
    // at its axis-derived width, not collapse to width="0". Scheduled at the
    // axis start and open to `now` == full TL_AXIS_W (900px).
    assert!(
        html.contains("width=\"900\""),
        "open span fills its geometric extent, not the (zero) total_ms: {html}"
    );
}

// Q10
#[test]
fn render_timeline_gantt_attempt_badge() {
    let retried = tl_step(
        StepKind::Activity,
        Some("flaky"),
        0,
        Some(1000),
        Some(100),
        Some(900),
        StepOutcome::Completed,
        Some(3),
    );
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at = Some(tl_base() + jiff::SignedDuration::from_millis(1000));
    let timeline = tl_timeline(vec![retried], None);
    let html = render_timeline_gantt(&timeline, &exec, tl_base()).into_string();
    assert!(html.contains("×3"), "attempt badge visible: {html}");
}

// Q11a
#[test]
fn pause_band_present_when_paused() {
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.paused_at = Some(tl_base() + jiff::SignedDuration::from_millis(2000));
    exec.pause_reason = Some("incident-4821".to_string());
    exec.pause_actor = Some("oncall@corp".to_string());
    let axis = GanttAxis::new(
        tl_base(),
        tl_base() + jiff::SignedDuration::from_millis(6000),
        220.0,
        900.0,
        300.0,
    );
    let band = pause_band_markup(&exec, &axis).expect("band present when paused");
    let html = band.into_string();
    assert!(html.contains("gantt-pause-band"), "band rect class: {html}");
    assert!(html.contains("incident-4821"), "reason labelled");
    assert!(html.contains("oncall@corp"), "actor labelled");
}

// Q11b
#[test]
fn pause_band_absent_when_not_paused() {
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.paused_at = None;
    let axis = GanttAxis::new(
        tl_base(),
        tl_base() + jiff::SignedDuration::from_millis(6000),
        220.0,
        900.0,
        300.0,
    );
    assert!(pause_band_markup(&exec, &axis).is_none());
}

// Q12a
#[test]
fn nd_marker_present_when_blocked() {
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.nd_blocked_at = Some(tl_base() + jiff::SignedDuration::from_millis(3000));
    exec.nd_block_reason = Some("expected ActivityScheduled got TimerStarted".to_string());
    exec.nd_block_count = 4;
    let axis = GanttAxis::new(
        tl_base(),
        tl_base() + jiff::SignedDuration::from_millis(6000),
        220.0,
        900.0,
        300.0,
    );
    let marker = nd_marker_markup(&exec, &axis).expect("marker present when nd-blocked");
    let html = marker.into_string();
    assert!(html.contains("gantt-nd-marker"), "marker class: {html}");
    assert!(html.contains("expected ActivityScheduled"), "reason shown");
    assert!(
        html.contains("nondeterminism-block"),
        "runbook path surfaced (as text, not a link): {html}"
    );
    assert!(
        !html.contains("<a "),
        "runbook path is not a clickable link (would 404 during triage): {html}"
    );
}

// Q12b
#[test]
fn nd_marker_absent_when_not_blocked() {
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.nd_blocked_at = None;
    let axis = GanttAxis::new(
        tl_base(),
        tl_base() + jiff::SignedDuration::from_millis(6000),
        220.0,
        900.0,
        300.0,
    );
    assert!(nd_marker_markup(&exec, &axis).is_none());
}

// Q12c: operator-controlled `pause_reason`/`pause_actor`/`nd_block_reason`
// go into SVG `<text>` bodies via `String::push_str`. Prove maud still
// HTML-escapes them. A refactor to `PreEscaped` or an attribute would
// regress this.
#[test]
fn pause_and_nd_reason_are_html_escaped_in_svg_text() {
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.paused_at = Some(tl_base() + jiff::SignedDuration::from_millis(1000));
    exec.pause_reason = Some("<script>alert(1)</script>".to_string());
    exec.pause_actor = Some("<b>bad</b>".to_string());
    exec.nd_blocked_at = Some(tl_base() + jiff::SignedDuration::from_millis(2000));
    exec.nd_block_reason = Some("<img src=x onerror=1>".to_string());
    let axis = GanttAxis::new(
        tl_base(),
        tl_base() + jiff::SignedDuration::from_millis(6000),
        220.0,
        900.0,
        300.0,
    );

    let pause = pause_band_markup(&exec, &axis)
        .expect("band present")
        .into_string();
    assert!(
        !pause.contains("<script>alert(1)</script>"),
        "pause reason must be escaped, not injected into the SVG <text>: {pause}"
    );
    assert!(
        !pause.contains("<b>bad</b>"),
        "pause actor must be escaped: {pause}"
    );
    assert!(
        pause.contains("&lt;script&gt;alert(1)&lt;/script&gt;"),
        "escaped pause reason present: {pause}"
    );

    let nd = nd_marker_markup(&exec, &axis)
        .expect("marker present")
        .into_string();
    assert!(
        !nd.contains("<img src=x onerror=1>"),
        "nd reason must be escaped in the SVG <text>: {nd}"
    );
    assert!(
        nd.contains("&lt;img src=x onerror=1&gt;"),
        "escaped nd reason present: {nd}"
    );
}

// Q13
#[test]
fn render_timeline_rollup_totals_and_slowest() {
    let rollup = TimelineRollup {
        total_wall_clock_ms: 42_000,
        busy_ms: 30_000,
        wait_ms: 9_000,
        slowest_step: Some(SlowestStep {
            name: Some("bottleneck_activity".to_string()),
            step_kind: StepKind::Activity,
            total_ms: 25_000,
        }),
        step_count_by_kind: std::collections::BTreeMap::new(),
    };
    let html = render_timeline_rollup(&rollup).into_string();
    assert!(html.contains(&format_ms(42_000)), "total wall-clock shown");
    assert!(html.contains(&format_ms(30_000)), "busy total shown");
    assert!(html.contains(&format_ms(9_000)), "wait total shown");
    assert!(html.contains("bottleneck_activity"), "slowest name shown");
    assert!(html.contains(&format_ms(25_000)), "slowest duration shown");
}

// Q14
#[test]
fn slowest_step_highlighted_with_id() {
    let steps = vec![
        tl_step(
            StepKind::Activity,
            Some("quick"),
            0,
            Some(100),
            Some(10),
            Some(90),
            StepOutcome::Completed,
            Some(1),
        ),
        tl_step(
            StepKind::Activity,
            Some("slow_one"),
            100,
            Some(9100),
            Some(50),
            Some(9050),
            StepOutcome::Completed,
            Some(1),
        ),
    ];
    // slowest_step_index picks the max total_ms step (index 1).
    let timeline = tl_timeline(
        steps,
        Some(SlowestStep {
            name: Some("slow_one".to_string()),
            step_kind: StepKind::Activity,
            total_ms: 9000,
        }),
    );
    assert_eq!(slowest_step_index(&timeline), Some(1));
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at = Some(tl_base() + jiff::SignedDuration::from_millis(9100));
    let html = render_timeline_gantt(&timeline, &exec, tl_base()).into_string();
    assert!(
        html.contains("id=\"slowest\""),
        "slowest anchor id present: {html}"
    );
    assert!(
        html.contains("gantt-span-slowest"),
        "slowest highlight class present"
    );
}

// Q15
#[test]
fn render_timeline_gantt_escapes_names() {
    let step = tl_step(
        StepKind::Activity,
        Some("<b>evil</b>"),
        0,
        Some(100),
        None,
        None,
        StepOutcome::Completed,
        None,
    );
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at = Some(tl_base() + jiff::SignedDuration::from_millis(100));
    let timeline = tl_timeline(vec![step], None);
    let html = render_timeline_gantt(&timeline, &exec, tl_base()).into_string();
    assert!(
        !html.contains("<b>evil</b>"),
        "a markup-char step name must be escaped: {html}"
    );
    assert!(html.contains("&lt;b&gt;evil"), "escaped form present");
}

// Q16
#[test]
fn timeline_step_cap_truncates_and_notes() {
    let n = MAX_RENDER_STEPS + 25;
    let steps: Vec<TimelineStep> = (0..n)
        .map(|i| {
            let off = i64::try_from(i).unwrap() * 10;
            tl_step(
                StepKind::Activity,
                Some("s"),
                off,
                Some(off + 5),
                None,
                None,
                StepOutcome::Completed,
                Some(1),
            )
        })
        .collect();
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at =
        Some(tl_base() + jiff::SignedDuration::from_millis(i64::try_from(n).unwrap() * 10));
    let timeline = tl_timeline(steps, None);
    let html = render_timeline_gantt(&timeline, &exec, tl_base()).into_string();
    // A "showing N of M" note when capped.
    assert!(
        html.contains(&MAX_RENDER_STEPS.to_string()) && html.contains(&n.to_string()),
        "truncation note names both the cap and the full count: {}",
        &html[..html.len().min(400)]
    );
}

// Q17 (#960): when the step list is capped, the slowest step must stay in
// the rendered set. Lane grouping can push it past the prefix. The rollup
// and the execution-detail Timeline link both advertise `#slowest`, so
// the `id="slowest"` element must always resolve.
#[test]
fn timeline_cap_keeps_slowest_step_rendered() {
    // MAX_RENDER_STEPS + 1 short Activity steps fill the first-lane prefix.
    // Then one slow SideEffect step (last lane) is lane-grouped *after*
    // every Activity, beyond the rendered prefix.
    let mut steps: Vec<TimelineStep> = (0..=MAX_RENDER_STEPS)
        .map(|i| {
            let off = i64::try_from(i).unwrap() * 10;
            tl_step(
                StepKind::Activity,
                Some("act"),
                off,
                Some(off + 5),
                None,
                None,
                StepOutcome::Completed,
                Some(1),
            )
        })
        .collect();
    // The slowest step: distinctly named, largest total_ms, last (SideEffect)
    // lane. Its index in `steps` is > MAX_RENDER_STEPS, and lane grouping
    // places it after all Activities, so it falls outside the prefix.
    steps.push(tl_step(
        StepKind::SideEffect,
        Some("SLOWEST_STEP"),
        0,
        Some(999_999),
        None,
        None,
        StepOutcome::Completed,
        None,
    ));
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at = Some(tl_base() + jiff::SignedDuration::from_millis(999_999));
    exec.state = "COMPLETED".to_string();
    let timeline = tl_timeline(steps, None);
    // Sanity: the slowest step is genuinely the SideEffect, and it is past the
    // rendered prefix (so the pre-fix code would have dropped its anchor).
    assert_eq!(slowest_step_index(&timeline), Some(MAX_RENDER_STEPS + 1));

    let html = render_timeline_gantt(&timeline, &exec, tl_base()).into_string();

    // Exactly one `#slowest` anchor is emitted — never zero (dangling link),
    // never more than one.
    assert_eq!(
        html.matches("id=\"slowest\"").count(),
        1,
        "exactly one id=\"slowest\" element: {}",
        &html[..html.len().min(400)]
    );
    // The anchored `<g id="slowest">…</g>` belongs to the slowest step.
    // Its distinctly-named title is inside the anchored group. Without the
    // fix it would be absent, being past the prefix.
    let anchor = html.find("id=\"slowest\"").expect("anchor present");
    let group_end = html[anchor..].find("</g>").expect("anchored group closes");
    let anchored_group = &html[anchor..anchor + group_end];
    assert!(
        anchored_group.contains("SLOWEST_STEP"),
        "the #slowest anchor wraps the slowest step's span: {anchored_group}"
    );
    // The truncation note is accurate about the extra row.
    assert!(
        html.contains("(plus the slowest)"),
        "truncation note flags the appended slowest step: {}",
        &html[..html.len().min(600)]
    );
}

// Q18 (#960): under the cap the slowest step is rendered in place, so the
// `#slowest` anchor resolves without any special-casing.
#[test]
fn timeline_slowest_anchor_present_under_cap() {
    let steps = vec![
        tl_step(
            StepKind::Activity,
            Some("quick"),
            0,
            Some(10),
            None,
            None,
            StepOutcome::Completed,
            Some(1),
        ),
        tl_step(
            StepKind::ChildWorkflow,
            Some("BIGGEST"),
            10,
            Some(5_000),
            None,
            None,
            StepOutcome::Completed,
            None,
        ),
    ];
    let mut exec = stub_execution();
    exec.started_at = tl_base();
    exec.completed_at = Some(tl_base() + jiff::SignedDuration::from_millis(5_000));
    exec.state = "COMPLETED".to_string();
    let timeline = tl_timeline(steps, None);
    let html = render_timeline_gantt(&timeline, &exec, tl_base()).into_string();
    assert_eq!(
        html.matches("id=\"slowest\"").count(),
        1,
        "exactly one id=\"slowest\" element under the cap"
    );
    // No "(plus the slowest)" note — the slowest is in place, not appended.
    assert!(!html.contains("(plus the slowest)"));
    let anchor = html.find("id=\"slowest\"").expect("anchor present");
    let group_end = html[anchor..].find("</g>").expect("group closes");
    assert!(
        html[anchor..anchor + group_end].contains("BIGGEST"),
        "the #slowest anchor wraps the actual slowest (child) step"
    );
}

// -----------------------------------------------------------------------
// Durable workflow-logs panel (issue #790, AC5)
// -----------------------------------------------------------------------

fn stub_log_line(
    seq: i64,
    level: &str,
    message: &str,
) -> autumn_harvest::models::HarvestWorkflowLog {
    autumn_harvest::models::HarvestWorkflowLog {
        id: seq,
        workflow_exec_id: uuid::Uuid::nil(),
        seq,
        level: level.to_string(),
        message: message.to_string(),
        occurred_at: jiff::Timestamp::now(),
    }
}

fn render_logs_detail(logs: &WorkflowLogsPanelData<'_>) -> String {
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    render_workflow_detail(
        &execution,
        0,
        &[],
        &[],
        &[],
        false,
        &[],
        0,
        &blocked,
        None,
        None,
        None,
        None,
        logs,
        &WorkflowActionEcho::default(),
        false,
    )
    .into_string()
}

#[test]
fn logs_panel_is_not_rendered_for_a_non_admin() {
    // Mirrors the API route's `require_admin`. A log message is free-form
    // author text, so a non-admin must not read through the UI what the
    // API would deny. `admin: false` is the `Default`, which is also what
    // every non-log detail test passes.
    let lines = [stub_log_line(0, "info", "SENSITIVE-BUSINESS-DETAIL")];
    let html = render_logs_detail(&WorkflowLogsPanelData {
        lines: &lines,
        admin: false,
        ..Default::default()
    });
    assert!(!html.contains("SENSITIVE-BUSINESS-DETAIL"));
    assert!(
        !html.contains(">Logs<"),
        "the panel heading must not render for a non-admin"
    );
}

#[test]
fn logs_panel_renders_lines_in_order_for_an_admin() {
    let lines = [
        stub_log_line(0, "info", "first-line"),
        stub_log_line(1, "warn", "second-line"),
        stub_log_line(2, "error", "third-line"),
    ];
    let html = render_logs_detail(&WorkflowLogsPanelData {
        lines: &lines,
        admin: true,
        ..Default::default()
    });
    assert!(html.contains(">Logs<"), "the panel heading must render");
    let first = html.find("first-line").expect("first line rendered");
    let second = html.find("second-line").expect("second line rendered");
    let third = html.find("third-line").expect("third line rendered");
    assert!(
        first < second && second < third,
        "lines must render in emission (seq) order"
    );
    for level in ["info", "warn", "error"] {
        assert!(html.contains(level), "level {level} must be shown");
    }
}

#[test]
fn logs_panel_escapes_a_hostile_author_message() {
    // A log message is arbitrary author text and can embed anything a
    // workflow formats into it -- including attacker-controlled input.
    let lines = [stub_log_line(0, "info", "<script>alert('xss')</script>")];
    let html = render_logs_detail(&WorkflowLogsPanelData {
        lines: &lines,
        admin: true,
        ..Default::default()
    });
    assert!(
        !html.contains("<script>alert"),
        "a log message must never render as live markup"
    );
    assert!(
        html.contains("&lt;script&gt;"),
        "the message must still be visible, escaped"
    );
}

#[test]
fn logs_panel_marks_the_active_level_filter() {
    // AC5's "with level filtering". The active link must be visually
    // distinguishable -- `class="active"` under a rule that actually
    // matches, or the operator has no feedback about what is applied.
    let html = render_logs_detail(&WorkflowLogsPanelData {
        lines: &[],
        level_filter: Some(autumn_harvest::WorkflowLogLevel::Warn),
        admin: true,
        ..Default::default()
    });
    assert!(
        html.contains("log-filters"),
        "the filter row must carry the scoped class its CSS rule targets"
    );
    assert!(
        html.contains(".log-filters a.active"),
        "a scoped stylesheet rule must exist for the active filter link, \
         or `class=\"active\"` renders identically to the others"
    );
    // Search the filter row only. The live root also holds the page URL
    // (issue #1982).
    let row = html.find("log-filters\"").expect("the filter row");
    let warn_link = row
        + html[row..]
            .find("log_level=warn")
            .expect("the warn filter link must render");
    let link_start = html[..warn_link].rfind("<a").expect("anchor open tag");
    assert!(
        html[link_start..warn_link].contains("active"),
        "the selected level's link must be marked active"
    );
}

#[test]
fn logs_panel_filter_links_preserve_the_event_page() {
    // The detail page has two independent view dimensions; a bare
    // `?log_level=` link would silently reset the event pager.
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let html = render_workflow_detail(
        &execution,
        0,
        &[],
        &[],
        &[],
        false,
        &[],
        3, // event_page
        &blocked,
        None,
        None,
        None,
        None,
        &WorkflowLogsPanelData {
            lines: &[],
            admin: true,
            ..Default::default()
        },
        &WorkflowActionEcho::default(),
        false,
    )
    .into_string();
    // maud escapes `&` inside an attribute value, which is the correct
    // HTML -- assert the escaped form rather than weakening the check.
    assert!(
        html.contains("?event_page=3&amp;log_level=warn"),
        "a level-filter link must carry the current event page"
    );
}

#[test]
fn jump_to_event_control_has_a_programmatically_associated_label() {
    // Every other `label`/control pair in this file relies on the
    // dashboard's own convention: a `<label>` wraps its control. The
    // browser associates the two even with no `for`/`id` pair. This
    // control alone rendered the label and the input as siblings, so a
    // screen reader announced the field with no accessible name at all.
    // Assert the wrapping structurally: the `jump_event` input must sit
    // between the `<label>` carrying "Jump to event:" and its close tag.
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let html = render_workflow_detail(
        &execution,
        150, // total_events, past DETAIL_EVENT_PAGE_SIZE so the control renders
        &[],
        &[],
        &[],
        false,
        &[],
        0,
        &blocked,
        None,
        None,
        None,
        None,
        &WorkflowLogsPanelData {
            lines: &[],
            admin: true,
            ..Default::default()
        },
        &WorkflowActionEcho::default(),
        false,
    )
    .into_string();

    let label_text_pos = html
        .find("Jump to event:")
        .expect("the jump-to-event control must render past the pagination threshold");
    let label_open = html[..label_text_pos]
        .rfind("<label")
        .expect("\"Jump to event:\" must be inside a <label>");
    let label_close = label_text_pos
        + html[label_text_pos..]
            .find("</label>")
            .expect("the label must be closed");
    let input_pos = html
        .find("name=\"jump_event\"")
        .expect("the jump_event input must render");
    assert!(
        label_open < input_pos && input_pos < label_close,
        "the jump_event input must be a descendant of its <label>, not a \
         sibling -- otherwise it has no programmatic accessible name"
    );
}

/// GREEN -- the fix under test (issue #1627): `event_page_error` and
/// `jump_event_error` must render inline, matching
/// `render_dead_letter_pagination_shows_page_error`/
/// `render_worker_pagination_shows_page_error`.
#[test]
fn render_workflow_detail_shows_event_page_and_jump_event_errors() {
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let html = render_workflow_detail(
        &execution,
        0,
        &[],
        &[],
        &[],
        false,
        &[],
        0,
        &blocked,
        None,
        Some("Invalid page 'nope'; expected a whole number. Showing page 1."),
        Some("Invalid jump_event 'zap'; expected a whole number. Jump ignored."),
        None,
        &WorkflowLogsPanelData::default(),
        &WorkflowActionEcho::default(),
        false,
    )
    .into_string();
    assert!(
        html.contains("field-error") && html.contains("Invalid page 'nope'"),
        "the event_page error must render inline: {html}"
    );
    assert!(
        html.contains("Invalid jump_event 'zap'"),
        "the jump_event error must render inline: {html}"
    );
}

/// Issue #2972: only an admin sees the answer form of an agent wait. A
/// refused answer reopens the form with the typed values, and the page
/// resolves its links from the run, one segment above the answer URL.
#[test]
fn render_workflow_detail_shows_the_answer_form_to_an_admin_only() {
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let render = |admin: bool, echo: &WorkflowActionEcho, at_action_url: bool| {
        render_workflow_detail(
            &execution,
            0,
            &[],
            &[],
            &[],
            false,
            &[],
            0,
            &blocked,
            None,
            None,
            None,
            None,
            &WorkflowLogsPanelData {
                admin,
                ..WorkflowLogsPanelData::default()
            },
            echo,
            at_action_url,
        )
        .into_string()
    };
    let html = render(false, &WorkflowActionEcho::default(), false);
    assert!(!html.contains("agent-answers"), "{html}");

    let html = render(true, &WorkflowActionEcho::default(), false);
    assert!(html.contains("/agent-answers/approval"), "{html}");
    assert!(html.contains("/agent-answers/authorization"), "{html}");
    assert!(html.contains("/agent-answers/demotion"), "{html}");
    assert!(html.contains("/agent-answers/reconcile"), "{html}");
    assert!(html.contains("/agent-answers/undo"), "{html}");
    assert!(!html.contains("<base"), "{html}");

    let echo = WorkflowActionEcho {
        answer_error: Some("the payload is not an Approval".to_string()),
        answer_signal_name: Some("tool_approval:0:0:c1".to_string()),
        answer_payload: Some("{\"verdict\":1}".to_string()),
        answer_key: Some("k1".to_string()),
        action_base: Some("../.."),
        ..Default::default()
    };
    let html = render(true, &echo, true);
    assert!(html.contains("the payload is not an Approval"), "{html}");
    assert!(html.contains(r#"value="tool_approval:0:0:c1""#), "{html}");
    assert!(html.contains(r#"value="k1""#), "{html}");
    assert!(html.contains(r#"<base href="../..">"#), "{html}");
}

/// RED before this fix (issue #1687): a failed Send signal / Reset to
/// event N / Trigger update submission redirected to `?flash={error}`
/// alone. The collapsed `<details>` re-rendered closed and empty.
/// The operator's signal name, JSON payload, reset event number/reason,
/// or update name/payload were gone. Only a generic top-of-page flash
/// remained. GREEN: `WorkflowActionEcho` keeps the relevant `<details>`
/// open, and pre-fills its inputs with what was submitted. It shows the
/// error next to the field that rejected it, matching the
/// `BackfillFormEcho` mechanism the backfill launcher already uses.
#[test]
fn render_workflow_detail_echoes_entered_values_on_action_form_errors() {
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let echo = WorkflowActionEcho {
        signal_error: Some("Invalid JSON payload: expected value".to_string()),
        signal_name: Some("approve".to_string()),
        signal_payload: Some("{not json".to_string()),
        reset_error: Some("invalid event number 'zz'; expected a whole number".to_string()),
        reset_event: Some("zz".to_string()),
        reset_reason: Some("rollback after incident".to_string()),
        update_error: Some("Invalid JSON payload: expected value".to_string()),
        update_name: Some("set_priority".to_string()),
        update_payload: Some("{also not json".to_string()),
        ..Default::default()
    };
    let html = render_workflow_detail(
        &execution,
        0,
        &[],
        &[],
        &[],
        false,
        &[],
        0,
        &blocked,
        None,
        None,
        None,
        None,
        &WorkflowLogsPanelData::default(),
        &echo,
        false,
    )
    .into_string();

    assert!(
        html.contains("Invalid JSON payload: expected value"),
        "the signal form's error must render inline: {html}"
    );
    assert!(
        html.contains(r#"name="signal_name" required placeholder="e.g. approve" value="approve""#),
        "the signal name the operator typed must be redisplayed, not blanked: {html}"
    );
    assert!(
        html.contains("{not json"),
        "the signal payload the operator typed must be redisplayed, not blanked: {html}"
    );

    assert!(
        html.contains("invalid event number") && html.contains("expected a whole number"),
        "the reset form's error must render inline: {html}"
    );
    assert!(
        html.contains(r#"name="reset_to_event_id" required placeholder="1" value="zz""#),
        "the reset event number the operator typed must be redisplayed, not blanked: {html}"
    );
    assert!(
        html.contains("rollback after incident"),
        "the reset reason the operator typed must be redisplayed, not blanked: {html}"
    );

    assert!(
        html.contains(
            r#"name="update_name" required placeholder="e.g. set_priority" value="set_priority""#
        ),
        "the update name the operator typed must be redisplayed, not blanked: {html}"
    );
    assert!(
        html.contains("{also not json"),
        "the update payload the operator typed must be redisplayed, not blanked: {html}"
    );
}

/// Companion to the echo test above. With no error, none of the three
/// action forms should be forced open. They stay collapsed by default,
/// same as every prior page load.
#[test]
fn render_workflow_detail_leaves_action_forms_collapsed_with_no_error() {
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let html = render_workflow_detail(
        &execution,
        0,
        &[],
        &[],
        &[],
        false,
        &[],
        0,
        &blocked,
        None,
        None,
        None,
        None,
        &WorkflowLogsPanelData::default(),
        &WorkflowActionEcho::default(),
        false,
    )
    .into_string();

    assert!(
        !html.contains("<details style=\"display:inline-block\" open"),
        "no action form should be forced open absent an error: {html}"
    );
}

/// RED before this fix (issue #1687). Serving the
/// detail page's markup directly as a rejected POST's response body
/// left every relative link and form action wrong. The body assumed
/// the document's own url was the canonical `/workflows/{id}` page.
/// The browser stays at `/workflows/{id}/signal` (or `/reset`,
/// `/trigger-update`) on a direct render. So `{id}/signal` would
/// resolve to the nonexistent `/workflows/{id}/{id}/signal`. Every
/// other relative link and pagination href would be wrong the same
/// way. GREEN: `rendered_at_action_url: true` emits a real `<base
/// href="..">` element. It re-establishes the same directory context
/// the canonical url gives, so every existing relative link resolves
/// correctly without being rewritten.
#[test]
fn render_workflow_detail_emits_a_base_tag_only_when_rendered_at_an_action_url() {
    let execution = stub_execution();
    let blocked = stub_blocked_on();
    let render = |rendered_at_action_url: bool| {
        render_workflow_detail(
            &execution,
            0,
            &[],
            &[],
            &[],
            false,
            &[],
            0,
            &blocked,
            None,
            None,
            None,
            None,
            &WorkflowLogsPanelData::default(),
            &WorkflowActionEcho::default(),
            rendered_at_action_url,
        )
        .into_string()
    };

    let from_get = render(false);
    assert!(
        !from_get.contains("<base "),
        "an ordinary GET page load must not carry a <base> element: {from_get}"
    );

    let from_post = render(true);
    assert!(
        from_post.contains(r#"<base href="..">"#),
        "a page rendered directly from a rejected action POST must carry <base href=\"..\">: {from_post}"
    );
}

/// RED before this fix (issue #1687). Take a relative reference
/// with an empty path: a bare `?event_page=1` link, or a GET `<form>`
/// with no `action`. It inherits the browser's *entire* current base
/// path, not just its directory. That differs from a path-relative
/// reference like `{id}/signal`, which merges
/// against only the base's directory. `<base href="..">` restores the
/// right directory for path-relative references. But a query-only one
/// under that base would still resolve to `/workflows/?event_page=1`,
/// dropping the execution id. GREEN: every pagination link and the
/// jump-to-event form's `action` are prefixed with the execution id
/// explicitly. They no longer depend on that distinction at all.
#[test]
fn render_workflow_detail_pagination_and_jump_form_are_execution_specific() {
    let execution = stub_execution();
    let exec_id_str = execution.id.to_string();
    let blocked = stub_blocked_on();
    let page_events: Vec<HarvestEvent> = Vec::new();
    let html = render_workflow_detail(
        &execution,
        150, // past DETAIL_EVENT_PAGE_SIZE so pagination and the jump form render
        &page_events,
        &[],
        &[],
        false,
        &[],
        1, // event_page, so both Previous and Next render
        &blocked,
        None,
        None,
        None,
        None,
        &WorkflowLogsPanelData::default(),
        &WorkflowActionEcho::default(),
        true, // rendered_at_action_url — the case the base-tag fix affects
    )
    .into_string();

    assert!(
        html.contains(&format!("href=\"{exec_id_str}?event_page=")),
        "pagination links must carry the execution id, not a bare '?event_page=': {html}"
    );
    assert!(
        html.contains(&format!(r#"form method="get" action="{exec_id_str}""#)),
        "the jump-to-event form must have an explicit execution-id action, \
         not rely on the browser's default form-submission target: {html}"
    );
}

#[test]
fn logs_panel_shows_the_truncation_banner_from_the_caller_probe() {
    // The marker sits at `seq = i64::MAX` and sorts LAST. The panel loads
    // only the first `WORKFLOW_LOG_PANEL_LIMIT` rows, so under the default
    // 1,000-line cap the marker never appears in the page. The flag must
    // therefore come from the caller's direct probe, not from scanning
    // `lines`; this fixture has a full page with NO marker in it.
    let lines: Vec<_> = (0..3).map(|i| stub_log_line(i, "info", "l")).collect();
    let html = render_logs_detail(&WorkflowLogsPanelData {
        lines: &lines,
        admin: true,
        truncated: true,
        ..Default::default()
    });
    assert!(
        html.contains("reached its per-execution log cap"),
        "a truncated run must show the banner even though the marker row is \
         not in this page"
    );
}

#[test]
fn logs_panel_distinguishes_a_read_failure_from_an_empty_log() {
    // During an incident (e.g. a node that has not run the migration),
    // the empty state would otherwise claim the sink is disabled. That is
    // the opposite of what happened.
    let failed = render_logs_detail(&WorkflowLogsPanelData {
        lines: &[],
        admin: true,
        read_failed: true,
        ..Default::default()
    });
    assert!(failed.contains("read failure, not an empty log"));
    assert!(
        !failed.contains("opt-in sink is enabled"),
        "a read failure must not be reported as a disabled sink"
    );

    let empty = render_logs_detail(&WorkflowLogsPanelData {
        lines: &[],
        admin: true,
        ..Default::default()
    });
    assert!(empty.contains("opt-in sink is enabled"));
    assert!(!empty.contains("read failure, not an empty log"));
}

#[test]
fn logs_panel_empty_state_names_the_active_filter() {
    let html = render_logs_detail(&WorkflowLogsPanelData {
        lines: &[],
        level_filter: Some(autumn_harvest::WorkflowLogLevel::Error),
        admin: true,
        ..Default::default()
    });
    assert!(
        html.contains("No log lines at this level."),
        "an empty FILTERED view must not claim the run logged nothing"
    );
}

#[test]
fn workflow_detail_href_preserves_both_dimensions() {
    assert_eq!(
        workflow_detail_href("abc-123", 0, None),
        "abc-123?event_page=0"
    );
    assert_eq!(
        workflow_detail_href("abc-123", 2, Some("error")),
        "abc-123?event_page=2&log_level=error"
    );
}

// ── issue #951: schedules management page — health, policy and drill-downs ──

/// A schedule with nothing wrong reports no health flags, so a healthy row
/// stays calm (AC3: "a healthy schedule reads as one calm row").
#[test]
fn schedule_health_healthy_row_has_no_flags() {
    let row = make_schedule(Some("payments"), None, false);
    let health = schedule_health(&row);
    assert!(
        health.is_healthy(),
        "an untouched schedule must read healthy"
    );
    assert_eq!(
        render_schedule_health_badges(&row).into_string(),
        "",
        "a healthy row must render no health badges"
    );
}

/// Each unhealthy condition the AC names gets its own flag + badge.
#[test]
fn schedule_health_flags_paused_exhausted_and_catchup_dropped() {
    let paused = make_schedule(Some("wf"), None, true);
    assert!(schedule_health(&paused).paused);
    assert!(!schedule_health(&paused).is_healthy());
    assert!(
        render_schedule_health_badges(&paused)
            .into_string()
            .contains("Paused")
    );

    let exhausted = HarvestSchedule {
        exhausted_at: Some(jiff::Timestamp::now()),
        exhausted_reason: Some("max_runs_exhausted".to_string()),
        ..make_schedule(Some("wf"), None, false)
    };
    assert!(schedule_health(&exhausted).exhausted);
    let html = render_schedule_health_badges(&exhausted).into_string();
    assert!(
        html.contains("Exhausted"),
        "exhausted badge missing: {html}"
    );
    assert!(
        html.contains("max_runs_exhausted"),
        "exhaustion reason must be surfaced: {html}"
    );

    let dropped = HarvestSchedule {
        last_catchup_dropped: 7,
        last_catchup_at: Some(jiff::Timestamp::now()),
        ..make_schedule(Some("wf"), None, false)
    };
    assert!(schedule_health(&dropped).catchup_dropped);
    let html = render_schedule_health_badges(&dropped).into_string();
    assert!(
        html.contains("Catchup dropped"),
        "catchup-dropped badge missing: {html}"
    );
    assert!(html.contains('7'), "dropped count must be shown: {html}");
}

/// An auto-paused schedule (#360) is unhealthy and distinguishable from a
/// hand-paused one.
#[test]
fn schedule_health_flags_auto_paused_distinctly() {
    let row = HarvestSchedule {
        is_paused: true,
        auto_paused_at: Some(jiff::Timestamp::now()),
        consecutive_failure_count: 3,
        ..make_schedule(Some("wf"), None, true)
    };
    let health = schedule_health(&row);
    assert!(health.auto_paused && health.paused);
    let html = render_schedule_health_badges(&row).into_string();
    assert!(
        html.contains("Auto-paused"),
        "auto-paused badge missing: {html}"
    );
}

/// AC3: unhealthy rows sort above healthy ones, and healthy rows keep their
/// existing `next_run_at`-ascending relative order.
#[test]
fn schedule_sort_puts_unhealthy_first_without_reordering_healthy_rows() {
    let t = |mins: i64| Some(jiff::Timestamp::now() + jiff::SignedDuration::from_mins(mins));
    let healthy_soon = HarvestSchedule {
        next_run_at: t(1),
        ..make_schedule(Some("a_soon"), None, false)
    };
    let healthy_later = HarvestSchedule {
        next_run_at: t(60),
        ..make_schedule(Some("b_later"), None, false)
    };
    let paused = HarvestSchedule {
        next_run_at: t(600),
        ..make_schedule(Some("z_paused"), None, true)
    };
    let mut rows = vec![
        (ShardId::new(0), healthy_soon.clone()),
        (ShardId::new(0), healthy_later.clone()),
        (ShardId::new(0), paused.clone()),
    ];
    sort_schedule_rows(&mut rows);
    assert_eq!(
        rows[0].1.id, paused.id,
        "unhealthy row must sort to the top"
    );
    assert_eq!(rows[1].1.id, healthy_soon.id);
    assert_eq!(rows[2].1.id, healthy_later.id);
}

/// The health filter narrows to unhealthy-only / healthy-only rows.
#[test]
fn schedule_health_filter_selects_unhealthy_rows() {
    let healthy = make_schedule(Some("ok"), None, false);
    let paused = make_schedule(Some("bad"), None, true);
    let filters = ScheduleUiFilters {
        health: ScheduleHealthFilter::Unhealthy,
        ..Default::default()
    };
    assert!(!filters.matches(ShardId::new(0), &healthy));
    assert!(filters.matches(ShardId::new(0), &paused));

    let filters = ScheduleUiFilters {
        health: ScheduleHealthFilter::Healthy,
        ..Default::default()
    };
    assert!(filters.matches(ShardId::new(0), &healthy));
    assert!(!filters.matches(ShardId::new(0), &paused));
}

#[test]
fn schedule_health_filter_parses_and_rejects_unknown_values() {
    assert_eq!(
        ScheduleHealthFilter::parse("Unhealthy").unwrap(),
        ScheduleHealthFilter::Unhealthy
    );
    assert_eq!(
        ScheduleHealthFilter::parse("Healthy").unwrap(),
        ScheduleHealthFilter::Healthy
    );
    assert_eq!(
        ScheduleHealthFilter::parse("").unwrap(),
        ScheduleHealthFilter::All
    );
    assert!(ScheduleHealthFilter::parse("bogus").is_err());
}

/// AC2: the catchup cell shows the effective policy (#484), its window, and
/// the drop count from the most recent recovery.
#[test]
fn schedule_catchup_label_reports_effective_policy_and_drops() {
    let skip_all = make_schedule(Some("wf"), None, false);
    assert!(schedule_catchup_label(&skip_all).contains("skip_all"));

    let windowed = HarvestSchedule {
        catchup_policy: Some("window".to_string()),
        catchup_window_secs: Some(3600),
        last_catchup_dropped: 4,
        ..make_schedule(Some("wf"), None, false)
    };
    let label = schedule_catchup_label(&windowed);
    assert!(label.contains("window"), "policy missing: {label}");
    assert!(label.contains("3600"), "window seconds missing: {label}");
    assert!(label.contains('4'), "drop count missing: {label}");

    // Legacy bool fallback: catchup = true with no policy column.
    let legacy = HarvestSchedule {
        catchup: true,
        ..make_schedule(Some("wf"), None, false)
    };
    assert!(schedule_catchup_label(&legacy).contains("unbounded"));
}

/// AC2: bounded-run state — remaining budget, `end_at`, and exhaustion reason.
#[test]
fn schedule_bounded_runs_label_reports_budget_end_at_and_reason() {
    let unbounded = make_schedule(Some("wf"), None, false);
    assert_eq!(schedule_bounded_runs_label(&unbounded), "—");

    let bounded = HarvestSchedule {
        max_runs: Some(10),
        runs_started: 4,
        ..make_schedule(Some("wf"), None, false)
    };
    let label = schedule_bounded_runs_label(&bounded);
    assert!(label.contains('6'), "remaining budget missing: {label}");
    assert!(label.contains("10"), "max_runs missing: {label}");

    let ends = HarvestSchedule {
        end_at: "2027-01-01T00:00:00Z".parse::<Timestamp>().ok(),
        ..make_schedule(Some("wf"), None, false)
    };
    assert!(schedule_bounded_runs_label(&ends).contains("2027-01-01"));

    let spent = HarvestSchedule {
        max_runs: Some(3),
        runs_started: 3,
        exhausted_at: Some(jiff::Timestamp::now()),
        exhausted_reason: Some("max_runs_exhausted".to_string()),
        ..make_schedule(Some("wf"), None, false)
    };
    let label = schedule_bounded_runs_label(&spent);
    assert!(
        label.contains("max_runs_exhausted"),
        "exhausted reason missing: {label}"
    );
}

/// AC2: the next-fire cell shows the jitter-adjusted effective fire time when
/// jitter is configured, and only `next_run_at` when it is not.
#[test]
fn schedule_next_fire_cell_shows_effective_time_only_with_jitter() {
    let at = "2026-09-01T12:00:00Z"
        .parse::<Timestamp>()
        .expect("valid fixture timestamp");

    let no_jitter = HarvestSchedule {
        next_run_at: Some(at),
        jitter_secs: 0,
        ..make_schedule(Some("wf"), None, false)
    };
    let html = schedule_next_fire_cell(&no_jitter).into_string();
    assert!(
        html.contains("2026-09-01 12:00:00"),
        "next_run_at missing: {html}"
    );
    assert!(
        !html.contains("effective"),
        "no effective line without jitter: {html}"
    );

    let jittered = HarvestSchedule {
        next_run_at: Some(at),
        jitter_secs: 300,
        ..make_schedule(Some("wf"), None, false)
    };
    let html = schedule_next_fire_cell(&jittered).into_string();
    assert!(
        html.contains("effective"),
        "jittered row must show the effective fire time: {html}"
    );
    assert!(html.contains("300s"), "jitter window missing: {html}");
}

/// AC2: the overlap policy (#241) is rendered, with the buffered depth when
/// the policy buffers.
#[test]
fn schedule_overlap_label_reports_policy_and_buffer_depth() {
    let skip = make_schedule(Some("wf"), None, false);
    assert!(schedule_overlap_label(&skip).contains("skip"));

    let buffered = HarvestSchedule {
        overlap_policy: "buffer_all".to_string(),
        buffered_runs: serde_json::json!(["2026-01-01T00:00:00Z", "2026-01-01T01:00:00Z"]),
        buffer_all_max: 50,
        ..make_schedule(Some("wf"), None, false)
    };
    let label = schedule_overlap_label(&buffered);
    assert!(label.contains("buffer_all"), "policy missing: {label}");
    assert!(label.contains('2'), "buffered depth missing: {label}");
    assert!(label.contains("50"), "buffer cap missing: {label}");
}

/// AC3: the page header counts unhealthy schedules so triage starts before
/// the operator reads a single row.
#[test]
fn schedule_health_summary_counts_each_unhealthy_bucket() {
    let rows = vec![
        (ShardId::new(0), make_schedule(Some("ok"), None, false)),
        (ShardId::new(0), make_schedule(Some("p"), None, true)),
        (
            ShardId::new(0),
            HarvestSchedule {
                exhausted_at: Some(jiff::Timestamp::now()),
                ..make_schedule(Some("e"), None, false)
            },
        ),
        (
            ShardId::new(0),
            HarvestSchedule {
                last_catchup_dropped: 2,
                ..make_schedule(Some("c"), None, false)
            },
        ),
    ];
    let summary = schedule_health_summary(&rows);
    assert!(
        summary.contains("1 paused"),
        "paused count missing: {summary}"
    );
    assert!(
        summary.contains("1 exhausted"),
        "exhausted count missing: {summary}"
    );
    assert!(
        summary.contains("1 catchup-dropped"),
        "catchup-dropped count missing: {summary}"
    );

    let all_healthy = vec![(ShardId::new(0), make_schedule(Some("ok"), None, false))];
    assert_eq!(
        schedule_health_summary(&all_healthy),
        "",
        "a healthy fleet needs no unhealthy summary"
    );
}

/// AC2/AC5/AC6/AC7: each row links to its preview, backfill and run-history
/// drill-downs.
#[test]
fn schedule_table_row_links_to_every_drill_down() {
    let row = make_schedule(Some("payments"), None, false);
    let id = row.id.to_string();
    let html = render_schedule_table(
        &[(ShardId::new(0), row)],
        false,
        &std::collections::HashMap::new(),
    )
    .into_string();
    for suffix in ["preview", "runs", "backfill"] {
        assert!(
            html.contains(&format!("schedules/{id}/{suffix}")),
            "row must link to the {suffix} drill-down: {html}"
        );
    }
}

// -- Preview drill-down (AC5) --

fn preview_entry(
    scheduled_at: &str,
    effective_at: Option<&str>,
    reason: &str,
) -> crate::api::ScheduleFirePreviewEntry {
    let parse = |s: &str| s.parse::<Timestamp>().expect("valid fixture timestamp");
    let effective = effective_at.map(parse);
    crate::api::ScheduleFirePreviewEntry {
        scheduled_at: parse(scheduled_at),
        local_at: scheduled_at.to_string(),
        effective_at: effective,
        effective_local_at: effective_at.map(str::to_string),
        reason: reason.to_string(),
        jitter_earliest_at: None,
        jitter_latest_at: None,
        would_skip_if_active: false,
    }
}

/// AC5: the preview shows effective vs. original vs. calendar-skipped entries.
#[test]
fn preview_page_distinguishes_effective_original_and_skipped_entries() {
    let row = make_schedule(Some("payments"), None, false);
    let preview = crate::api::SchedulePreview {
        entries: vec![
            preview_entry(
                "2026-09-01T12:00:00Z",
                Some("2026-09-01T12:02:00Z"),
                "cron+jitter",
            ),
            preview_entry("2026-09-02T12:00:00Z", None, "skipped:calendar-excluded"),
            preview_entry("2026-09-03T12:00:00Z", Some("2026-09-03T12:00:00Z"), "cron"),
        ],
        is_paused: false,
        pause_reason: None,
        from: jiff::Timestamp::now(),
        count_requested: 10,
        end_at: None,
        remaining_runs: None,
        exhausted_reason: None,
    };
    let html =
        render_schedule_preview_page(&row, ShardId::new(0), &preview, 10, None).into_string();
    assert!(
        html.contains("2026-09-01 12:00:00"),
        "original instant missing: {html}"
    );
    assert!(
        html.contains("2026-09-01 12:02:00"),
        "effective instant missing: {html}"
    );
    assert!(
        html.contains("cron+jitter"),
        "jitter reason missing: {html}"
    );
    assert!(
        html.contains("skipped:calendar-excluded"),
        "calendar-skip reason missing: {html}"
    );
    assert!(!html.contains("<script"), "no script tags: {html}");
}

/// AC5 (#543): a bounded schedule whose preview truncates to zero entries must
/// say *why*, not render a blank panel (AC8).
#[test]
fn preview_page_explains_zero_entries_for_a_bounded_schedule() {
    let row = HarvestSchedule {
        max_runs: Some(5),
        runs_started: 5,
        exhausted_at: Some(jiff::Timestamp::now()),
        exhausted_reason: Some("max_runs_exhausted".to_string()),
        ..make_schedule(Some("payments"), None, false)
    };
    let preview = crate::api::SchedulePreview {
        entries: vec![],
        is_paused: false,
        pause_reason: None,
        from: jiff::Timestamp::now(),
        count_requested: 10,
        end_at: None,
        remaining_runs: Some(0),
        exhausted_reason: Some("max_runs_exhausted".to_string()),
    };
    let html =
        render_schedule_preview_page(&row, ShardId::new(0), &preview, 10, None).into_string();
    assert!(
        html.contains("max_runs_exhausted"),
        "must name the exhaustion reason: {html}"
    );
    assert!(
        html.contains("no upcoming fire times") || html.contains("No upcoming fire times"),
        "must render an explicit empty state: {html}"
    );
}

/// A paused schedule's preview says so rather than rendering an empty table.
#[test]
fn preview_page_explains_zero_entries_for_a_paused_schedule() {
    let row = make_schedule(Some("payments"), None, true);
    let preview = crate::api::SchedulePreview {
        entries: vec![],
        is_paused: true,
        pause_reason: Some("operator hold".to_string()),
        from: jiff::Timestamp::now(),
        count_requested: 10,
        end_at: None,
        remaining_runs: None,
        exhausted_reason: None,
    };
    let html =
        render_schedule_preview_page(&row, ShardId::new(0), &preview, 10, None).into_string();
    assert!(html.contains("paused") || html.contains("Paused"));
    assert!(
        html.contains("operator hold"),
        "pause reason missing: {html}"
    );
}

// -- Run history drill-down (AC7) --

fn run_entry(
    state: &str,
    origin: &str,
    nominal: Option<&str>,
) -> crate::schedule_runs::ScheduleRunEntry {
    let parse = |s: &str| s.parse::<Timestamp>().expect("valid fixture timestamp");
    crate::schedule_runs::ScheduleRunEntry {
        execution_id: uuid::Uuid::new_v4(),
        nominal_fire_time: nominal.map(parse),
        started_at: parse("2026-09-01T12:00:00Z"),
        completed_at: Some(parse("2026-09-01T12:01:00Z")),
        state: state.to_string(),
        outcome: crate::schedule_runs::collapse_outcome(state),
        error: None,
        origin: Some(origin.to_string()),
    }
}

fn runs_response(
    runs: Vec<crate::schedule_runs::ScheduleRunEntry>,
    status: crate::shard_fanout::FanoutStatus,
    shards: Vec<crate::schedule_runs::RunsShardInspection>,
) -> crate::schedule_runs::ScheduleRunsResponse {
    crate::schedule_runs::ScheduleRunsResponse {
        schedule_id: uuid::Uuid::new_v4(),
        status,
        next_run_at: None,
        runs,
        summary: crate::schedule_runs::ScheduleRunSummary {
            succeeded: 3,
            failed: 1,
            total: 4,
            summary_complete: matches!(status, crate::shard_fanout::FanoutStatus::Complete),
            ..Default::default()
        },
        limit: 20,
        next_cursor: None,
        shards,
    }
}

/// AC7: newest-first rows carry nominal fire time, origin, a terminal state
/// badge, and link to the execution detail view.
#[test]
fn runs_page_renders_rows_with_origin_state_and_execution_links() {
    let row = make_schedule(Some("payments"), None, false);
    let runs = vec![
        run_entry("COMPLETED", "scheduled", Some("2026-09-01T12:00:00Z")),
        run_entry("FAILED", "backfill", Some("2026-08-31T12:00:00Z")),
        run_entry("RUNNING", "manual_trigger", None),
    ];
    let exec_ids: Vec<_> = runs.iter().map(|r| r.execution_id).collect();
    let response = runs_response(runs, crate::shard_fanout::FanoutStatus::Complete, vec![]);
    let html = render_schedule_runs_page(
        &row,
        ShardId::new(0),
        &response,
        &ScheduleRunsView::default(),
        None,
        None,
    )
    .into_string();

    for id in &exec_ids {
        assert!(
            html.contains(&format!("workflows/{id}")),
            "run must link to the execution detail view: {html}"
        );
    }
    // Origin and state names also appear in the page chrome (the summary
    // note, the footer's "Backfill" link) and in the stylesheet's
    // `.COMPLETED` / `.FAILED` rules. So assert on the table cells.
    for origin in ["scheduled", "backfill", "manual_trigger"] {
        assert!(
            html.contains(&format!("<td><code>{origin}</code></td>")),
            "{origin} origin cell missing: {html}"
        );
    }
    for state in ["COMPLETED", "FAILED", "RUNNING"] {
        assert!(
            html.contains(&format!(">{state}</span>")),
            "{state} badge missing: {html}"
        );
    }
    assert!(
        html.contains("2026-09-01 12:00:00"),
        "nominal fire time missing: {html}"
    );
    // Scheduled-only cadence summary.
    assert!(
        html.contains("Scheduled-run summary") || html.contains("scheduled-run summary"),
        "cadence summary heading missing: {html}"
    );
}

/// AC7: a `status: partial` response renders a visible "some shards
/// unreachable" banner rather than silently truncated data.
#[test]
fn runs_page_renders_partial_shard_banner() {
    let row = make_schedule(Some("payments"), None, false);
    let response = runs_response(
        vec![run_entry(
            "COMPLETED",
            "scheduled",
            Some("2026-09-01T12:00:00Z"),
        )],
        crate::shard_fanout::FanoutStatus::Partial,
        vec![
            crate::schedule_runs::RunsShardInspection {
                shard_id: 0,
                status: "inspected",
                error: None,
            },
            crate::schedule_runs::RunsShardInspection {
                shard_id: 1,
                status: "unavailable",
                error: Some("connection refused".to_string()),
            },
        ],
    );
    let html = render_schedule_runs_page(
        &row,
        ShardId::new(0),
        &response,
        &ScheduleRunsView::default(),
        None,
        None,
    )
    .into_string();
    assert!(
        html.contains("some shards unreachable") || html.contains("Some shards unreachable"),
        "partial-shard banner missing: {html}"
    );
    assert!(
        html.contains("connection refused"),
        "shard error detail missing: {html}"
    );
    assert!(
        html.contains("counts may be understated") || html.contains("may be understated"),
        "summary must be flagged as possibly understated: {html}"
    );
}

/// AC8: a schedule that has never run renders an explicit message, not a
/// blank panel.
#[test]
fn runs_page_renders_no_runs_yet_empty_state() {
    let row = make_schedule(Some("payments"), None, false);
    let response = runs_response(vec![], crate::shard_fanout::FanoutStatus::Complete, vec![]);
    let html = render_schedule_runs_page(
        &row,
        ShardId::new(0),
        &response,
        &ScheduleRunsView::default(),
        None,
        None,
    )
    .into_string();
    assert!(
        html.contains("no runs yet") || html.contains("No runs yet"),
        "no-runs empty state missing: {html}"
    );
}

/// AC7: an `unavailable` status is louder still — no shard could be inspected.
#[test]
fn runs_page_renders_unavailable_banner_when_no_shard_answered() {
    let row = make_schedule(Some("payments"), None, false);
    let response = runs_response(
        vec![],
        crate::shard_fanout::FanoutStatus::Unavailable,
        vec![crate::schedule_runs::RunsShardInspection {
            shard_id: 0,
            status: "unavailable",
            error: Some("pool timeout".to_string()),
        }],
    );
    let html = render_schedule_runs_page(
        &row,
        ShardId::new(0),
        &response,
        &ScheduleRunsView::default(),
        None,
        None,
    )
    .into_string();
    assert!(
        html.contains("No shard could be reached") || html.contains("no shard could be reached"),
        "unavailable banner missing: {html}"
    );
    assert!(
        !html.contains("No runs yet"),
        "must not claim 'no runs' when nothing could be read: {html}"
    );
}

// -- Backfill launcher (AC6) --

/// AC6: the form collects a start/end window and posts to the dry-run preview
/// step, never straight to the dispatching endpoint.
#[test]
fn backfill_form_posts_to_the_preview_step_first() {
    let row = make_schedule(Some("payments"), None, false);
    let id = row.id.to_string();
    let html =
        render_schedule_backfill_form(&row, ShardId::new(0), None, &BackfillFormEcho::default())
            .into_string();
    assert!(
        html.contains(&format!("schedules/{id}/backfill")),
        "form must post to the backfill route: {html}"
    );
    assert!(
        html.contains("name=\"stage\" value=\"preview\""),
        "the form must submit the dry-run stage, never a bare commit: {html}"
    );
    assert!(
        !html.contains("value=\"commit\""),
        "the launcher form must never offer a direct commit: {html}"
    );
    assert!(
        html.contains("name=\"from\""),
        "start field missing: {html}"
    );
    assert!(html.contains("name=\"to\""), "end field missing: {html}");
    assert!(!html.contains("<script"), "no script tags: {html}");
}

/// AC6: the confirmation step shows the dry-run's planned count before the
/// operator can dispatch anything.
#[test]
fn backfill_confirm_shows_planned_count_before_dispatch() {
    let row = make_schedule(Some("payments"), None, false);
    let id = row.id.to_string();
    let parse = |s: &str| s.parse::<Timestamp>().expect("valid fixture timestamp");
    let dry_run = crate::api::ScheduleBackfillResponse {
        status: "dry_run".to_string(),
        schedule_id: row.id,
        kind: crate::api::ScheduleKind::Workflow,
        name: "payments".to_string(),
        from: parse("2026-08-01T00:00:00Z"),
        to: parse("2026-08-02T00:00:00Z"),
        planned_timestamps: vec![parse("2026-08-01T00:00:00Z"), parse("2026-08-01T01:00:00Z")],
        total: 24,
        dispatched: 20,
        skipped: 4,
        failed: 0,
        skipped_reasons: std::collections::HashMap::from([("already_exists".to_string(), 4usize)]),
        partial_shard_failures: vec![],
        paused_schedule_warning: None,
    };
    let form = BackfillFormParams {
        from: "2026-08-01T00:00:00Z".to_string(),
        to: "2026-08-02T00:00:00Z".to_string(),
        max_count: Some(100),
        include_paused: false,
    };
    let html =
        render_schedule_backfill_confirm(&row, ShardId::new(0), &dry_run, &form).into_string();
    // Assert on the labelled cells: the inlined stylesheet contains bare
    // "24"/"20" on several lines, so a plain `contains` proves nothing.
    assert!(
        html.contains("<dt>Planned slots</dt><dd>24</dd>"),
        "planned total missing: {html}"
    );
    assert!(
        html.contains("<dt>Would dispatch</dt><dd>20</dd>"),
        "would-dispatch count missing: {html}"
    );
    assert!(
        html.contains("already_exists"),
        "skip reasons must be shown: {html}"
    );
    assert!(
        html.contains(&format!("action=\"../../schedules/{id}/backfill\"")),
        "confirm must post to the dispatching endpoint: {html}"
    );
    assert!(
        html.contains("name=\"stage\" value=\"commit\""),
        "confirm must carry the explicit commit stage: {html}"
    );
    // The window must round-trip so the committed backfill is the one previewed.
    assert!(html.contains("2026-08-01T00:00:00Z"));
    assert!(html.contains("2026-08-02T00:00:00Z"));
}

/// A backfill window with nothing in it must not offer a dispatch button.
#[test]
fn backfill_confirm_disables_dispatch_for_an_empty_window() {
    let row = make_schedule(Some("payments"), None, false);
    let parse = |s: &str| s.parse::<Timestamp>().expect("valid fixture timestamp");
    let dry_run = crate::api::ScheduleBackfillResponse {
        status: "dry_run".to_string(),
        schedule_id: row.id,
        kind: crate::api::ScheduleKind::Workflow,
        name: "payments".to_string(),
        from: parse("2026-08-01T00:00:00Z"),
        to: parse("2026-08-01T00:00:01Z"),
        planned_timestamps: vec![],
        total: 0,
        dispatched: 0,
        skipped: 0,
        failed: 0,
        skipped_reasons: std::collections::HashMap::new(),
        partial_shard_failures: vec![],
        paused_schedule_warning: None,
    };
    let form = BackfillFormParams {
        from: "2026-08-01T00:00:00Z".to_string(),
        to: "2026-08-01T00:00:01Z".to_string(),
        max_count: None,
        include_paused: false,
    };
    let html =
        render_schedule_backfill_confirm(&row, ShardId::new(0), &dry_run, &form).into_string();
    assert!(
        html.contains("Nothing to backfill"),
        "empty window must render an explicit message: {html}"
    );
    // The page inlines the stylesheet, so a bare `contains("disabled")`
    // would be satisfied by a CSS rule. Assert the button is simply absent.
    assert!(
        !html.contains("type=\"submit\""),
        "an empty window must not offer a dispatch button at all: {html}"
    );
    assert!(
        !html.contains("value=\"commit\""),
        "an empty window must not carry a commit stage: {html}"
    );
}

/// The backfill form parses its own inputs; a malformed window is a rendered
/// error, never a 500.
#[test]
fn backfill_form_params_reject_a_malformed_window() {
    assert!(BackfillFormParams::parse("not-a-date", "2026-08-02T00:00:00Z", None, false).is_err());
    assert!(
        BackfillFormParams::parse("2026-08-02T00:00:00Z", "2026-08-01T00:00:00Z", None, false)
            .is_err()
    );
    let ok = BackfillFormParams::parse(
        "2026-08-01T00:00:00Z",
        "2026-08-02T00:00:00Z",
        Some(50),
        true,
    )
    .expect("a well-formed window parses");
    assert_eq!(ok.max_count, Some(50));
    assert!(ok.include_paused);
}

/// Collect the contents of every `onsubmit="…"` attribute in a document.
/// A test can then assert on what reaches the inline JavaScript context.
/// In the document as a whole, an escaped name is harmless display text.
fn onsubmit_attribute_values(html: &str) -> Vec<String> {
    html.match_indices("onsubmit=\"")
        .filter_map(|(start, marker)| {
            let value_start = start + marker.len();
            html[value_start..]
                .find('"')
                .map(|end| html[value_start..value_start + end].to_string())
        })
        .collect()
}

/// Names never reach a JavaScript string literal. Confirmations interpolate
/// only the schedule UUID, so a hostile workflow name cannot break out of the
/// inline `confirm('...')` handler.
#[test]
fn schedule_row_confirmations_never_interpolate_names() {
    let hostile = "evil'); alert(1);//";
    let row = make_schedule(Some(hostile), None, false);
    let html = render_schedule_table(
        &[(ShardId::new(0), row)],
        false,
        &std::collections::HashMap::new(),
    )
    .into_string();

    let handlers = onsubmit_attribute_values(&html);
    assert!(
        !handlers.is_empty(),
        "the row is expected to carry confirmation handlers: {html}"
    );
    for handler in &handlers {
        assert!(
            !handler.contains("alert"),
            "a workflow name must never be interpolated into an inline handler: {handler}"
        );
        assert!(
            !handler.contains("evil"),
            "a workflow name must never be interpolated into an inline handler: {handler}"
        );
    }
    // A markup-bearing name is escaped into display text, never rendered raw.
    let markup_name = "</code><script>alert(1)</script>";
    let markup_row = make_schedule(Some(markup_name), None, false);
    let markup_html = render_schedule_table(
        &[(ShardId::new(0), markup_row)],
        false,
        &std::collections::HashMap::new(),
    )
    .into_string();
    assert!(
        !markup_html.contains("<script"),
        "a markup-bearing name must be escaped, not rendered: {markup_html}"
    );
    assert!(
        markup_html.contains("&lt;script&gt;"),
        "the name must appear escaped as display text: {markup_html}"
    );
}

// -- issue #951 review follow-ups: bugs the first round shipped --

/// The polarity of `dry_run` versus the UI's `commit` stage.
///
/// These are opposites. Getting them the same way round makes the
/// "Preview backfill" button *dispatch* while the confirmation button only
/// projects. The confirmation page then reads "Nothing has been dispatched
/// yet." over the counts of runs it just launched. This is a pure test
/// because the end-to-end version needs a database.
#[test]
fn backfill_request_dry_run_is_the_inverse_of_the_commit_stage() {
    let params = BackfillFormParams {
        from: "2026-08-01T00:00:00Z".to_string(),
        to: "2026-08-02T00:00:00Z".to_string(),
        max_count: None,
        include_paused: false,
    };
    // The preview stage must project.
    let commit = false;
    let request = params
        .to_request(!commit)
        .expect("a normalised window converts");
    assert!(
        request.dry_run,
        "the preview stage must send dry_run = true"
    );
    // The commit stage must dispatch.
    let commit = true;
    let request = params
        .to_request(!commit)
        .expect("a normalised window converts");
    assert!(
        !request.dry_run,
        "the commit stage must send dry_run = false"
    );
}

/// `to_request` carries the window and options through unchanged, so the
/// committed backfill is provably the one that was previewed.
#[test]
fn backfill_request_round_trips_the_previewed_window() {
    let params = BackfillFormParams::parse(
        "2026-08-01T00:00:00Z",
        "2026-08-02T06:30:00Z",
        Some(42),
        true,
    )
    .expect("a well-formed window parses");
    let request = params.to_request(true).expect("converts");
    assert_eq!(
        autumn_harvest::time::rfc3339(request.from),
        "2026-08-01T00:00:00+00:00"
    );
    assert_eq!(
        autumn_harvest::time::rfc3339(request.to),
        "2026-08-02T06:30:00+00:00"
    );
    assert_eq!(request.max_count, Some(42));
    assert!(request.include_paused);
    // And the normalised strings the confirmation round-trips are the same
    // instants, so a re-parse cannot drift.
    let reparsed = BackfillFormParams::parse(
        &params.from,
        &params.to,
        params.max_count,
        params.include_paused,
    )
    .expect("normalised values re-parse");
    assert_eq!(reparsed, params);
}

/// Every link out of a drill-down page carries the `../../` that reaches the
/// UI mount point. A link that forgets it resolves under the schedule id and
/// 404s — which is invisible to a `contains` assertion on the path itself.
#[test]
fn drilldown_pages_link_out_with_the_mount_point_prefix() {
    let row = make_schedule(Some("payments"), None, false);
    let id = row.id.to_string();
    let response = runs_response(
        vec![run_entry(
            "COMPLETED",
            "scheduled",
            Some("2026-09-01T12:00:00Z"),
        )],
        crate::shard_fanout::FanoutStatus::Complete,
        vec![],
    );
    let response = crate::schedule_runs::ScheduleRunsResponse {
        next_cursor: Some(
            "2026-09-01T12:00:00.000000Z|00000000-0000-0000-0000-000000000001".to_string(),
        ),
        ..response
    };
    let html = render_schedule_runs_page(
        &row,
        ShardId::new(0),
        &response,
        &ScheduleRunsView {
            limit: Some(5),
            limit_raw: String::new(),
            origin: Some("scheduled".to_string()),
            state: None,
        },
        None,
        None,
    )
    .into_string();

    // Nav chrome.
    for leaf in [
        "workflows",
        "workers",
        "schedules",
        "dead-letters",
        "build-routing",
    ] {
        assert!(
            html.contains(&format!("href=\"../../{leaf}\"")),
            "nav link to {leaf} must be mount-relative: {html}"
        );
    }
    assert!(
        !html.contains("href=\"workflows\""),
        "a bare depth-0 nav href would 404 from a drill-down: {html}"
    );
    // The next-page link, and the filters it must preserve.
    assert!(
        html.contains(&format!("href=\"../../schedules/{id}/runs?cursor=")),
        "the next-page link must be mount-relative: {html}"
    );
    assert!(
        html.contains("&limit=5") && html.contains("&origin=scheduled"),
        "the next-page link must carry the filters the cursor was computed under: {html}"
    );
}

/// A committed backfill's flash reaches the run-history page it redirects to.
#[test]
fn runs_page_renders_the_backfill_flash() {
    let row = make_schedule(Some("payments"), None, false);
    let response = runs_response(vec![], crate::shard_fanout::FanoutStatus::Complete, vec![]);
    let html = render_schedule_runs_page(
        &row,
        ShardId::new(0),
        &response,
        &ScheduleRunsView::default(),
        Some("Backfill dispatched 6 of 6 planned run(s); 0 skipped, 1 failed."),
        None,
    )
    .into_string();
    assert!(
        html.contains("Backfill dispatched 6 of 6 planned run(s); 0 skipped, 1 failed."),
        "the flash must be rendered, not silently dropped: {html}"
    );
}

/// A per-row action redirects to the list, not to a path nested under the
/// schedule id.
#[test]
fn schedule_redirect_depth_resolves_to_the_list() {
    let per_row = schedule_redirect_from(2, "Paused it");
    let location = per_row
        .headers()
        .get("location")
        .and_then(|v| v.to_str().ok())
        .expect("a redirect carries a location");
    assert!(
        location.starts_with("../schedules?flash="),
        "a /schedules/{{id}}/pause redirect must climb one segment: {location}"
    );

    let bulk = schedule_redirect_from(1, "Paused 3");
    let location = bulk
        .headers()
        .get("location")
        .and_then(|v| v.to_str().ok())
        .expect("a redirect carries a location");
    assert!(
        location.starts_with("schedules?flash="),
        "a /schedules/bulk-pause redirect is already at the right depth: {location}"
    );
}

/// The bulk actions must act on exactly the set the list counted, health
/// filter included — the confirmation dialog quotes that count.
#[test]
fn bulk_filters_apply_the_health_filter() {
    let healthy = make_schedule(Some("healthy"), None, false);
    let unhealthy = HarvestSchedule {
        last_catchup_dropped: 3,
        ..make_schedule(Some("dropping"), None, false)
    };
    let filters = parse_schedule_bulk_filters(&ScheduleBulkParams {
        target: None,
        kind: None,
        paused: None,
        health: Some("Unhealthy".to_string()),
        shard_id: None,
        return_to: None,
    })
    .unwrap();
    assert!(
        !filters.matches(ShardId::new(0), &healthy),
        "a healthy schedule must not be swept up by a health=Unhealthy bulk action"
    );
    assert!(filters.matches(ShardId::new(0), &unhealthy));
}

/// PR #1437: a malformed `shard_id` in a bulk-action
/// POST must reject the request. It must not silently drop to "no
/// shard restriction" and pause/resume schedules on every shard,
/// instead of the one the operator scoped the action to.
#[test]
fn parse_schedule_bulk_filters_rejects_invalid_shard_id() {
    let result = parse_schedule_bulk_filters(&ScheduleBulkParams {
        target: None,
        kind: None,
        paused: None,
        health: None,
        shard_id: Some("north".to_string()),
        return_to: None,
    });
    assert!(
        result.is_err(),
        "an invalid shard_id must reject the bulk action, not broaden it to all shards"
    );
}

#[test]
fn parse_schedule_bulk_filters_accepts_valid_shard_id() {
    let filters = parse_schedule_bulk_filters(&ScheduleBulkParams {
        target: None,
        kind: None,
        paused: None,
        health: None,
        shard_id: Some("2".to_string()),
        return_to: None,
    })
    .unwrap();
    assert_eq!(filters.shard_id, Some(2));
}

#[test]
fn parse_schedule_bulk_filters_blank_or_missing_shard_id_is_not_an_error() {
    let filters = parse_schedule_bulk_filters(&ScheduleBulkParams {
        target: None,
        kind: None,
        paused: None,
        health: None,
        shard_id: None,
        return_to: None,
    })
    .unwrap();
    assert_eq!(filters.shard_id, None);

    let filters = parse_schedule_bulk_filters(&ScheduleBulkParams {
        target: None,
        kind: None,
        paused: None,
        health: None,
        shard_id: Some("   ".to_string()),
        return_to: None,
    })
    .unwrap();
    assert_eq!(filters.shard_id, None);
}

/// PR #1437: a bulk-action redirect used to always
/// land on a bare, unfiltered `schedules?flash=…`. That dropped
/// whatever the operator was filtered to, including an unresolved
/// invalid value and its inline error. `schedule_bulk_redirect_to`
/// must preserve a valid `return_to` instead.
#[test]
fn schedule_bulk_redirect_to_preserves_a_valid_return_to() {
    let response =
        schedule_bulk_redirect_to(Some("../schedules?kind=zombie&target=billing"), "Paused 3");
    let location = response
        .headers()
        .get(axum::http::header::LOCATION)
        .expect("redirect must set Location")
        .to_str()
        .unwrap();
    assert!(
        location.starts_with("../schedules?kind=zombie&target=billing&flash="),
        "the operator's filtered view, invalid value included, must survive \
         the redirect: {location}"
    );
}

/// A `return_to` that does not match the Schedules page's own path
/// shape must never be trusted as a redirect target. It is an
/// operator-supplied form field, so a hand-crafted or foreign value
/// falls back to the safe default instead of an open redirect.
#[test]
fn schedule_bulk_redirect_to_rejects_a_foreign_return_to() {
    for unsafe_value in [
        "https://evil.example/phish",
        "//evil.example",
        "workflows",
        "schedulesXYZ",
        // Bare "schedules" (no "../") is the pre-fix shape. It 404s
        // when resolved against the bulk-action POST URL, so it must
        // not be trusted either — see `schedule_bulk_redirect_to`'s
        // own doc comment.
        "schedules?kind=Workflow",
        // A form-decoded control character (a raw newline, here)
        // would make `HeaderValue::try_from` reject the `Location`
        // header. That is an internal error after a mutation that
        // already succeeded (#1437).
        "../schedules?x=a\nb",
    ] {
        let response = schedule_bulk_redirect_to(Some(unsafe_value), "Paused 1");
        let location = response
            .headers()
            .get(axum::http::header::LOCATION)
            .expect("redirect must set Location")
            .to_str()
            .unwrap();
        assert!(
            location.starts_with("../schedules?flash="),
            "an unrecognized return_to ({unsafe_value:?}) must fall back to the \
             safe default, not redirect off the Schedules page: {location}"
        );
    }
}

#[test]
fn schedule_bulk_redirect_to_falls_back_when_return_to_is_absent() {
    let response = schedule_bulk_redirect_to(None, "Resumed 2");
    let location = response
        .headers()
        .get(axum::http::header::LOCATION)
        .expect("redirect must set Location")
        .to_str()
        .unwrap();
    assert!(location.starts_with("../schedules?flash="), "{location}");
}

#[test]
fn schedule_return_to_path_round_trips_invalid_filters() {
    let filters = ScheduleUiFilters::default();
    let filter_raw = ScheduleUiFilterRaw {
        kind: "zombie".to_string(),
        kind_error: Some("bad kind".to_string()),
        ..ScheduleUiFilterRaw::default()
    };
    let path = schedule_return_to_path(&filters, &filter_raw, DEFAULT_SCHEDULE_PAGE_SIZE, "", None);
    assert_eq!(path, "../schedules?kind=zombie");
}

#[test]
fn schedule_return_to_path_is_bare_schedules_when_no_filters_are_set() {
    let filters = ScheduleUiFilters::default();
    let filter_raw = ScheduleUiFilterRaw::default();
    let path = schedule_return_to_path(&filters, &filter_raw, DEFAULT_SCHEDULE_PAGE_SIZE, "", None);
    assert_eq!(path, "../schedules");
}

#[test]
fn render_schedule_bulk_actions_includes_return_to_for_both_forms() {
    let filters = ScheduleUiFilters {
        target: Some("billing".to_string()),
        ..ScheduleUiFilters::default()
    };
    let filter_raw = ScheduleUiFilterRaw::default();
    let html = render_schedule_bulk_actions(
        &filters,
        &filter_raw,
        DEFAULT_SCHEDULE_PAGE_SIZE,
        "",
        None,
        3,
        "3 Workflow",
    )
    .into_string();
    assert_eq!(
        html.matches("name=\"return_to\" value=\"../schedules?target=billing\"")
            .count(),
        2,
        "both the pause and resume forms must carry the filtered return_to: {html}"
    );
}

/// A paused DAG schedule cannot be committed (the endpoint rejects it), so
/// the confirmation must not offer a button that can only fail.
#[test]
fn backfill_confirm_refuses_to_offer_a_commit_for_a_paused_dag() {
    let row = make_schedule(None, Some("nightly_etl"), true);
    let parse = |s: &str| s.parse::<Timestamp>().expect("valid fixture timestamp");
    let dry_run = crate::api::ScheduleBackfillResponse {
        status: "dry_run".to_string(),
        schedule_id: row.id,
        kind: crate::api::ScheduleKind::Dag,
        name: "nightly_etl".to_string(),
        from: parse("2026-08-01T00:00:00Z"),
        to: parse("2026-08-02T00:00:00Z"),
        planned_timestamps: vec![parse("2026-08-01T00:00:00Z")],
        total: 24,
        dispatched: 24,
        skipped: 0,
        failed: 0,
        skipped_reasons: std::collections::HashMap::new(),
        partial_shard_failures: vec![],
        paused_schedule_warning: Some("Schedule is paused; …".to_string()),
    };
    let form = BackfillFormParams {
        from: "2026-08-01T00:00:00Z".to_string(),
        to: "2026-08-02T00:00:00Z".to_string(),
        max_count: None,
        include_paused: true,
    };
    let html =
        render_schedule_backfill_confirm(&row, ShardId::new(0), &dry_run, &form).into_string();
    assert!(
        html.contains("paused, so a backfill cannot be dispatched"),
        "must explain why the commit is unavailable: {html}"
    );
    assert!(
        !html.contains("value=\"commit\""),
        "must not offer a commit that the endpoint will reject: {html}"
    );
}

/// The rejection path echoes the operator's window back into the form.
#[test]
fn backfill_form_echoes_submitted_values_on_rejection() {
    let row = make_schedule(Some("payments"), None, false);
    let echo = BackfillFormEcho {
        from: "2026-08-01T00:00:00Z".to_string(),
        to: "not-a-date".to_string(),
        max_count: "50".to_string(),
        include_paused: true,
    };
    let html = render_schedule_backfill_form(
        &row,
        ShardId::new(0),
        Some("invalid end 'not-a-date'"),
        &echo,
    )
    .into_string();
    assert!(
        html.contains("value=\"2026-08-01T00:00:00Z\""),
        "start lost: {html}"
    );
    assert!(html.contains("value=\"not-a-date\""), "end lost: {html}");
    assert!(html.contains("value=\"50\""), "max count lost: {html}");
    assert!(html.contains("checked"), "include-paused lost: {html}");
    assert!(
        html.contains("Backfill not started"),
        "error missing: {html}"
    );
}

/// The "Needs attention" strip counts the whole filtered set, so it cannot
/// under-report a fleet-wide problem when the page is one of many.
#[test]
fn health_summary_is_computed_over_the_filtered_set_not_the_page() {
    let all: Vec<(ShardId, HarvestSchedule)> = (0..30)
        .map(|i| {
            (
                ShardId::new(0),
                make_schedule(Some(&format!("wf_{i}")), None, true),
            )
        })
        .collect();
    let summary = schedule_health_summary(&all);
    assert!(
        summary.contains("30 paused"),
        "the summary must count every filtered row: {summary}"
    );
    // A page slice would report 25 with the default page size. The page
    // renderer gets the full-set summary, so it displays the value
    // computed here.
    let page: Vec<(ShardId, HarvestSchedule)> = all.iter().take(25).cloned().collect();
    assert!(schedule_health_summary(&page).contains("25 paused"));
}

/// An exhausted schedule with no recorded reason still gets a badge.
#[test]
fn health_badges_render_bare_exhausted_without_a_reason() {
    let row = HarvestSchedule {
        exhausted_at: Some(jiff::Timestamp::now()),
        exhausted_reason: None,
        ..make_schedule(Some("wf"), None, false)
    };
    let html = render_schedule_health_badges(&row).into_string();
    assert!(
        html.contains("Exhausted"),
        "bare exhausted badge missing: {html}"
    );
    assert!(
        !html.contains("Exhausted:"),
        "no dangling separator: {html}"
    );
}

/// `next_run_at` absent but jitter configured: nothing to offset, so no
/// effective line.
#[test]
fn next_fire_cell_has_no_effective_line_without_a_next_run() {
    let row = HarvestSchedule {
        next_run_at: None,
        jitter_secs: 600,
        ..make_schedule(Some("wf"), None, false)
    };
    let html = schedule_next_fire_cell(&row).into_string();
    assert!(
        !html.contains("effective"),
        "no next_run_at means no effective fire time: {html}"
    );
}

/// The "show only unhealthy" shortcut keeps the other active filters and
/// does not stack a second `health=` param.
#[test]
fn unhealthy_shortcut_link_preserves_other_filters() {
    let filters = ScheduleUiFilters {
        target: Some("billing".to_string()),
        kind: ScheduleKindFilter::Workflow,
        paused: SchedulePausedFilter::All,
        health: ScheduleHealthFilter::All,
        shard_id: Some(1),
    };
    let filter_raw = ScheduleUiFilterRaw {
        kind: "Workflow".to_string(),
        shard_id: "1".to_string(),
        ..ScheduleUiFilterRaw::default()
    };
    let qs = build_schedule_query_string(
        DEFAULT_SCHEDULE_PAGE_SIZE,
        "",
        &ScheduleUiFilters {
            health: ScheduleHealthFilter::All,
            ..filters
        },
        &filter_raw,
        None,
    );
    assert!(qs.contains("target=billing"), "target lost: {qs}");
    assert!(qs.contains("kind=Workflow"), "kind lost: {qs}");
    assert!(qs.contains("shard_id=1"), "shard lost: {qs}");
    assert!(
        !qs.contains("health="),
        "the shortcut supplies health itself; the suffix must not repeat it: {qs}"
    );
}

// -- Backfill window and auto-pause regressions --

/// Issue #951: a submitted window with sub-second precision must reach the
/// API unchanged. `SecondsFormat::Secs` truncated both bounds. An `interval:`
/// backfill treats `from` as its first slot. So `…00.900Z` normalised to
/// `…00Z` shifts every slot in the plan rather than merely respelling it.
#[test]
fn backfill_window_preserves_sub_second_precision() {
    let params = BackfillFormParams::parse(
        "2026-08-01T00:00:00.900Z",
        "2026-08-01T06:00:00.250Z",
        None,
        false,
    )
    .expect("a fractional-second window parses");
    assert_eq!(
        params.from, "2026-08-01T00:00:00.900Z",
        "the start must not be truncated to whole seconds"
    );
    assert_eq!(params.to, "2026-08-01T06:00:00.250Z");

    let request = params.to_request(true).expect("converts");
    assert_eq!(
        request.from.subsec_millisecond(),
        900,
        "the request must carry the submitted precision"
    );
    assert_eq!(request.to.subsec_millisecond(), 250);

    // A whole-second window still normalises to the clean spelling.
    let whole =
        BackfillFormParams::parse("2026-08-01T00:00:00Z", "2026-08-02T00:00:00Z", None, false)
            .expect("parses");
    assert_eq!(whole.from, "2026-08-01T00:00:00Z");
    assert_eq!(whole.to, "2026-08-02T00:00:00Z");
}

/// Issue #951: the scheduler's auto-pause (#360) sets `auto_paused_at` without
/// setting `is_paused`, so a row can be non-firing with `is_paused = false`.
/// Keying the row actions on `is_paused` alone showed an "Auto-paused" badge
/// next to a **Pause** button, leaving no way to restore firing.
#[test]
fn an_auto_paused_schedule_is_offered_resume_not_pause() {
    let auto_paused = HarvestSchedule {
        is_paused: false,
        auto_paused_at: Some(jiff::Timestamp::now()),
        consecutive_failure_count: 5,
        ..make_schedule(Some("flaky_wf"), None, false)
    };
    assert!(
        schedule_is_resumable(&auto_paused),
        "an auto-paused schedule must be treated as resumable"
    );

    let id = auto_paused.id.to_string();
    let html = render_schedule_table(
        &[(ShardId::new(0), auto_paused)],
        false,
        &std::collections::HashMap::new(),
    )
    .into_string();
    assert!(
        html.contains(&format!("schedules/{id}/resume")),
        "an auto-paused row must offer Resume: {html}"
    );
    assert!(
        !html.contains(&format!("schedules/{id}/pause")),
        "an auto-paused row must not offer Pause: {html}"
    );
    assert!(
        html.contains("Auto-paused"),
        "the badge must still say why: {html}"
    );
}

/// A plainly active schedule is still offered Pause, and a hand-paused one
/// Resume — the fix must not invert the ordinary cases.
#[test]
fn resumability_is_unchanged_for_ordinary_schedules() {
    let active = make_schedule(Some("active_wf"), None, false);
    assert!(!schedule_is_resumable(&active));

    let paused = make_schedule(Some("paused_wf"), None, true);
    assert!(schedule_is_resumable(&paused));

    let active_id = active.id.to_string();
    let html = render_schedule_table(
        &[(ShardId::new(0), active)],
        false,
        &std::collections::HashMap::new(),
    )
    .into_string();
    assert!(html.contains(&format!("schedules/{active_id}/pause")));
    assert!(!html.contains(&format!("schedules/{active_id}/resume")));
}

// -- Unlimited run cap and exhaustion regressions --

/// Issue #951: `max_runs = 0` is the engine's "unlimited" (every bound check
/// guards on `max > 0`, pinned by `backfill_max_runs_zero_is_treated_as_unlimited`),
/// so it must not render as a spent budget.
#[test]
fn a_zero_run_cap_reads_as_unlimited_not_spent() {
    let unlimited_by_zero = HarvestSchedule {
        max_runs: Some(0),
        runs_started: 12,
        ..make_schedule(Some("legacy_wf"), None, false)
    };
    assert_eq!(
        schedule_bounded_runs_label(&unlimited_by_zero),
        "—",
        "max_runs = 0 must not render a budget at all"
    );
    assert!(
        !schedule_is_bounded_out(&unlimited_by_zero, jiff::Timestamp::now()),
        "max_runs = 0 must never count as bounded out"
    );
    assert!(
        schedule_health(&unlimited_by_zero).is_healthy(),
        "a zero-cap schedule is unlimited, so it reads healthy"
    );
}

/// Issue #951: `exhausted_at` is stamped asynchronously, so a row can be
/// terminal on its live bounds while the column is still NULL. Reading the
/// column alone rendered such a row as a calm Active schedule. The health
/// filter excluded it, and the sort put it below the unhealthy rows.
#[test]
fn a_row_bounded_out_before_its_tick_stamped_it_reads_exhausted() {
    let now = jiff::Timestamp::now();

    let budget_spent = HarvestSchedule {
        max_runs: Some(5),
        runs_started: 5,
        exhausted_at: None,
        ..make_schedule(Some("spent_wf"), None, false)
    };
    assert!(schedule_is_bounded_out(&budget_spent, now));
    assert!(schedule_health_at(&budget_spent, now).exhausted);
    let html = render_schedule_health_badges(&budget_spent).into_string();
    assert!(html.contains("Exhausted"), "badge missing: {html}");
    assert!(
        html.contains("run budget spent"),
        "an unstamped exhaustion must still name its bound: {html}"
    );

    let past_cutoff = HarvestSchedule {
        end_at: Some(now - jiff::SignedDuration::from_hours(1)),
        exhausted_at: None,
        ..make_schedule(Some("cutoff_wf"), None, false)
    };
    assert!(schedule_is_bounded_out(&past_cutoff, now));
    let html = render_schedule_health_badges(&past_cutoff).into_string();
    assert!(html.contains("past end_at"), "cutoff bound missing: {html}");

    // A cutoff still in the future is not bounded out.
    let future_cutoff = HarvestSchedule {
        end_at: Some(now + jiff::SignedDuration::from_hours(1)),
        ..make_schedule(Some("future_wf"), None, false)
    };
    assert!(!schedule_is_bounded_out(&future_cutoff, now));
    assert!(schedule_health_at(&future_cutoff, now).is_healthy());
}

/// The live-bounds derivation must also drive the filter and the sort, not
/// just the badge — that was the substance of the finding.
#[test]
fn a_live_bounded_out_row_is_filtered_and_sorted_as_unhealthy() {
    let now = jiff::Timestamp::now();
    let bounded_out = HarvestSchedule {
        max_runs: Some(3),
        runs_started: 3,
        exhausted_at: None,
        next_run_at: Some(now + jiff::SignedDuration::from_hours(10)),
        ..make_schedule(Some("z_bounded"), None, false)
    };
    let healthy = HarvestSchedule {
        next_run_at: Some(now + jiff::SignedDuration::from_mins(1)),
        ..make_schedule(Some("a_healthy"), None, false)
    };

    let filters = ScheduleUiFilters {
        health: ScheduleHealthFilter::Unhealthy,
        ..Default::default()
    };
    assert!(
        filters.matches(ShardId::new(0), &bounded_out),
        "health=Unhealthy must include a row bounded out on live fields"
    );
    assert!(!filters.matches(ShardId::new(0), &healthy));

    let mut rows = vec![
        (ShardId::new(0), healthy),
        (ShardId::new(0), bounded_out.clone()),
    ];
    sort_schedule_rows(&mut rows);
    assert_eq!(
        rows[0].1.id, bounded_out.id,
        "a live-bounded-out row must sort above a healthy one despite firing later"
    );
}

// -- Pending-slot bound and auto-pause preview regressions --

/// Issue #951: the `end_at` bound is about the pending slot, not the wall
/// clock. `schedule_overdue` tests `next_run_at >= end_at`; comparing `now`
/// is wrong in both directions.
#[test]
fn end_at_exhaustion_is_judged_on_the_pending_slot() {
    let now = jiff::Timestamp::now();
    let cutoff = now + jiff::SignedDuration::from_hours(2);

    // Next slot is already past the cutoff, but the clock is not: the
    // scheduler will never fire this again, so it is bounded out.
    let slot_past_cutoff = HarvestSchedule {
        end_at: Some(cutoff),
        next_run_at: Some(cutoff + jiff::SignedDuration::from_mins(1)),
        ..make_schedule(Some("slot_past"), None, false)
    };
    assert!(
        schedule_is_bounded_out(&slot_past_cutoff, now),
        "a next slot at/past end_at means no legal slot remains"
    );

    // The clock has passed the cutoff, but an overdue slot from before it is
    // still legal and the tick will process it: NOT bounded out.
    let overdue_legal_slot = HarvestSchedule {
        end_at: Some(now - jiff::SignedDuration::from_hours(1)),
        next_run_at: Some(now - jiff::SignedDuration::from_hours(2)),
        ..make_schedule(Some("overdue_legal"), None, false)
    };
    assert!(
        !schedule_is_bounded_out(&overdue_legal_slot, now),
        "an overdue slot from before the cutoff is still fireable"
    );

    // A slot comfortably before the cutoff is fine.
    let healthy = HarvestSchedule {
        end_at: Some(cutoff),
        next_run_at: Some(now + jiff::SignedDuration::from_mins(5)),
        ..make_schedule(Some("healthy"), None, false)
    };
    assert!(!schedule_is_bounded_out(&healthy, now));

    // No pending slot at all: fall back to the wall clock.
    let no_slot_past_cutoff = HarvestSchedule {
        end_at: Some(now - jiff::SignedDuration::from_hours(1)),
        next_run_at: None,
        ..make_schedule(Some("no_slot"), None, false)
    };
    assert!(schedule_is_bounded_out(&no_slot_past_cutoff, now));

    let no_slot_before_cutoff = HarvestSchedule {
        end_at: Some(cutoff),
        next_run_at: None,
        ..make_schedule(Some("no_slot_ok"), None, false)
    };
    assert!(!schedule_is_bounded_out(&no_slot_before_cutoff, now));
}

/// `max_runs = 0` is unlimited, so the *preview* must not report a spent
/// budget either. The list cell and the shared computation must both map
/// the raw cap to unlimited.
#[test]
fn a_zero_run_cap_is_unlimited_in_the_shared_budget_helper() {
    assert_eq!(
        crate::api::schedule_remaining_runs(Some(0), 12),
        None,
        "max_runs = 0 is unlimited, not a spent budget"
    );
    assert_eq!(crate::api::schedule_remaining_runs(Some(-1), 3), None);
    assert_eq!(crate::api::schedule_remaining_runs(None, 3), None);
    assert_eq!(crate::api::schedule_remaining_runs(Some(10), 4), Some(6));
    assert_eq!(
        crate::api::schedule_remaining_runs(Some(3), 9),
        Some(0),
        "a genuinely spent positive cap still reports zero"
    );
}

/// Issue #951: an auto-paused schedule previews empty, and the page says
/// why rather than blaming the expression.
#[test]
fn preview_page_explains_an_auto_paused_schedule() {
    let row = HarvestSchedule {
        is_paused: false,
        auto_paused_at: Some(jiff::Timestamp::now()),
        consecutive_failure_count: 4,
        ..make_schedule(Some("flaky_wf"), None, false)
    };
    let preview = crate::api::SchedulePreview {
        entries: vec![],
        is_paused: false,
        pause_reason: Some(
            "auto-paused after 4 consecutive failures; resume to restore firing".to_string(),
        ),
        from: jiff::Timestamp::now(),
        count_requested: 10,
        end_at: None,
        remaining_runs: None,
        exhausted_reason: None,
    };
    let html =
        render_schedule_preview_page(&row, ShardId::new(0), &preview, 10, None).into_string();
    assert!(
        html.contains("auto-paused"),
        "the banner must name auto-pause: {html}"
    );
    assert!(
        html.contains("4 consecutive failures"),
        "the reason must be surfaced: {html}"
    );
    assert!(
        !html.contains("produces no future firings"),
        "must not blame the expression for an auto-pause: {html}"
    );
}

// -- issue #1293 regression --

/// The scheduler's secondary `end_at` guard in `scheduler/` rejects a
/// fire when the jitter-adjusted `effective_fire_time` is at or past
/// `end_at`. It rejects the fire even when the raw slot is still before
/// `end_at`. This predicate must judge the same pending time. Otherwise
/// the badge, the filter and the sort report the schedule as healthy. The
/// tick never fires it again.
#[test]
fn end_at_exhaustion_accounts_for_jitter() {
    let now = jiff::Timestamp::now();
    let id =
        uuid::Uuid::parse_str("00000000-0000-0000-0000-000000001293").expect("valid fixture uuid");
    let next_run_at = "2026-09-01T12:00:00Z"
        .parse::<Timestamp>()
        .expect("valid fixture timestamp");
    let jitter_secs = 300i64;

    let offset = autumn_harvest::policy::compute_jitter_offset(
        id,
        next_run_at,
        std::time::Duration::from_secs(jitter_secs.cast_unsigned()),
    );
    let effective_fire_time = next_run_at
        + jiff::SignedDuration::try_from(offset).expect("offset fits in a jiff duration");
    assert!(
        effective_fire_time > next_run_at,
        "fixture needs a non-zero offset to exercise the jitter path"
    );

    // The raw slot is still before end_at. Its jitter-adjusted fire time
    // is not. The tick never dispatches this slot.
    let row = HarvestSchedule {
        id,
        next_run_at: Some(next_run_at),
        jitter_secs,
        end_at: Some(effective_fire_time),
        ..make_schedule(Some("jittered_wf"), None, false)
    };
    assert!(
        schedule_is_bounded_out(&row, now),
        "a slot whose jitter-adjusted fire time is at/past end_at is bounded out"
    );

    // An unjittered schedule still judges the raw slot only. The common
    // case must not regress.
    let unjittered = HarvestSchedule {
        next_run_at: Some(next_run_at),
        jitter_secs: 0,
        end_at: Some(next_run_at + jiff::SignedDuration::from_mins(1)),
        ..make_schedule(Some("plain_wf"), None, false)
    };
    assert!(!schedule_is_bounded_out(&unjittered, now));
}

// -- issue #1568 regression --

/// Build a jittered row whose raw slot is before `end_at` but whose
/// jitter-adjusted fire time is not. Only the raw slot is legal for a
/// caller that cannot see the scheduler's real candidate slot.
fn jitter_past_cutoff_row() -> HarvestSchedule {
    let id =
        uuid::Uuid::parse_str("00000000-0000-0000-0000-000000001568").expect("valid fixture uuid");
    let next_run_at = "2026-09-01T12:00:00Z"
        .parse::<Timestamp>()
        .expect("valid fixture timestamp");
    let jitter_secs = 300i64;
    let effective = crate::api::effective_fire_time(id, Some(next_run_at), jitter_secs)
        .expect("jittered schedule has an effective fire time");
    assert!(effective > next_run_at, "fixture needs a non-zero offset");
    HarvestSchedule {
        id,
        next_run_at: Some(next_run_at),
        jitter_secs,
        end_at: Some(effective),
        ..make_schedule(Some("jitter_cutoff_wf"), None, false)
    }
}

/// A calendar can rebase the slot before jitter. The row cannot show the
/// rebased slot, so the check must judge the raw slot only.
#[test]
fn end_at_exhaustion_ignores_jitter_when_calendar_is_set() {
    let now = jiff::Timestamp::now();
    let row = HarvestSchedule {
        calendar_name: Some("us_holidays".to_string()),
        ..jitter_past_cutoff_row()
    };
    assert!(
        !schedule_is_bounded_out(&row, now),
        "an unknown rebased slot must not be reported as exhausted"
    );

    let raw_past_cutoff = HarvestSchedule {
        end_at: row.next_run_at,
        ..row
    };
    assert!(
        schedule_is_bounded_out(&raw_past_cutoff, now),
        "a raw slot at or past end_at is still exhausted"
    );
}

/// `MostRecent` and `Window` can pick a later slot than `next_run_at`.
#[test]
fn end_at_exhaustion_ignores_jitter_for_slot_selecting_catchup() {
    let now = jiff::Timestamp::now();
    for (policy, window_secs) in [("most_recent", None), ("window", Some(3600))] {
        let row = HarvestSchedule {
            catchup: true,
            catchup_policy: Some(policy.to_string()),
            catchup_window_secs: window_secs,
            ..jitter_past_cutoff_row()
        };
        assert!(
            !schedule_is_bounded_out(&row, now),
            "{policy}: the selected slot is unknown, so judge the raw slot"
        );
    }
}

/// `SkipAll`, `Unbounded` and no policy all fire `next_run_at` first. They
/// keep the jitter-adjusted judgement from issue #1293.
#[test]
fn end_at_exhaustion_keeps_jitter_for_first_slot_catchup() {
    let now = jiff::Timestamp::now();
    for (policy, catchup) in [
        (Some("skip_all"), false),
        (Some("unbounded"), true),
        (None, false),
        (None, true),
    ] {
        let row = HarvestSchedule {
            catchup,
            catchup_policy: policy.map(str::to_string),
            ..jitter_past_cutoff_row()
        };
        assert!(
            schedule_is_bounded_out(&row, now),
            "{policy:?}/{catchup}: the first slot is exact, so jitter applies"
        );
    }
}

/// A calendar alone forces the raw slot, whatever the catchup policy is.
#[test]
fn end_at_exhaustion_calendar_overrides_first_slot_catchup() {
    let now = jiff::Timestamp::now();
    for policy in ["skip_all", "unbounded"] {
        let row = HarvestSchedule {
            calendar_name: Some("us_holidays".to_string()),
            catchup_policy: Some(policy.to_string()),
            ..jitter_past_cutoff_row()
        };
        assert!(
            !schedule_is_bounded_out(&row, now),
            "{policy}: a calendar can rebase the slot, so judge the raw slot"
        );
    }
}

/// An unknown policy string uses the legacy `catchup` bool, as the
/// scheduler does. `Window` with no seconds still selects a slot.
#[test]
fn end_at_exhaustion_catchup_fallbacks_match_the_scheduler() {
    let now = jiff::Timestamp::now();
    for catchup in [false, true] {
        let unknown = HarvestSchedule {
            catchup,
            catchup_policy: Some("future_mode".to_string()),
            ..jitter_past_cutoff_row()
        };
        assert!(
            schedule_is_bounded_out(&unknown, now),
            "unknown/{catchup}: the bool fallback fires the first slot"
        );
    }
    let window_no_secs = HarvestSchedule {
        catchup_policy: Some("window".to_string()),
        catchup_window_secs: None,
        ..jitter_past_cutoff_row()
    };
    assert!(!schedule_is_bounded_out(&window_no_secs, now));
}

/// A calendar with no pending slot still falls back to the wall clock.
#[test]
fn end_at_exhaustion_calendar_with_no_slot_uses_wall_clock() {
    let now = jiff::Timestamp::now();
    let row = HarvestSchedule {
        next_run_at: None,
        calendar_name: Some("us_holidays".to_string()),
        end_at: Some(now - jiff::SignedDuration::from_hours(1)),
        ..jitter_past_cutoff_row()
    };
    assert!(schedule_is_bounded_out(&row, now));
}

/// A jittered schedule with no pending slot still falls back to the wall
/// clock. `effective_fire_time` returns `None` when `next_run_at` is
/// `None`, regardless of `jitter_secs`.
#[test]
fn end_at_exhaustion_falls_back_to_wall_clock_with_no_pending_slot() {
    let now = jiff::Timestamp::now();

    let no_slot_past_cutoff = HarvestSchedule {
        next_run_at: None,
        jitter_secs: 300,
        end_at: Some(now - jiff::SignedDuration::from_hours(1)),
        ..make_schedule(Some("no_slot_jittered"), None, false)
    };
    assert!(schedule_is_bounded_out(&no_slot_past_cutoff, now));

    let no_slot_before_cutoff = HarvestSchedule {
        next_run_at: None,
        jitter_secs: 300,
        end_at: Some(now + jiff::SignedDuration::from_hours(1)),
        ..make_schedule(Some("no_slot_jittered_ok"), None, false)
    };
    assert!(!schedule_is_bounded_out(&no_slot_before_cutoff, now));
}

/// The backfill confirmation interpolates the schedule UUID into its
/// `confirm(...)` string, and passes it through `js_escape` on the way.
#[test]
fn backfill_confirm_handler_carries_only_escaped_identifiers() {
    let row = make_schedule(Some("evil'); alert(1);//"), None, false);
    let parse = |s: &str| s.parse::<Timestamp>().expect("valid fixture timestamp");
    let dry_run = crate::api::ScheduleBackfillResponse {
        status: "dry_run".to_string(),
        schedule_id: row.id,
        kind: crate::api::ScheduleKind::Workflow,
        name: "evil'); alert(1);//".to_string(),
        from: parse("2026-08-01T00:00:00Z"),
        to: parse("2026-08-02T00:00:00Z"),
        planned_timestamps: vec![parse("2026-08-01T00:00:00Z")],
        total: 1,
        dispatched: 1,
        skipped: 0,
        failed: 0,
        skipped_reasons: std::collections::HashMap::new(),
        partial_shard_failures: vec![],
        paused_schedule_warning: None,
    };
    let form = BackfillFormParams {
        from: "2026-08-01T00:00:00Z".to_string(),
        to: "2026-08-02T00:00:00Z".to_string(),
        max_count: None,
        include_paused: false,
    };
    let html =
        render_schedule_backfill_confirm(&row, ShardId::new(0), &dry_run, &form).into_string();
    for handler in onsubmit_attribute_values(&html) {
        assert!(
            !handler.contains("alert") && !handler.contains("evil"),
            "the schedule name must never reach the inline handler: {handler}"
        );
    }
}

// ── Issue #1982: the filter field and live refresh ───────────────────────

fn list_html(filter: &ListFilterField<'_>, has_next: bool) -> String {
    render_workflow_list(
        &[],
        0,
        DEFAULT_PAGE_SIZE,
        has_next,
        None,
        None,
        None,
        "",
        None,
        "",
        None,
        None,
        0,
        &[],
        "",
        None,
        None,
        filter,
    )
    .into_string()
}

#[test]
fn workflow_list_loads_the_live_script_and_marks_regions() {
    let html = list_html(&ListFilterField::default(), false);
    assert_eq!(html.matches("<script").count(), 1, "{html}");
    assert!(
        html.contains(r#"<script src="assets/live.js" defer></script>"#),
        "{html}"
    );
    assert!(
        html.contains(r#"data-live-stream="../workflows/changes/stream""#),
        "{html}"
    );
    assert!(
        html.contains(r#"id="live-results" data-live-region"#),
        "{html}"
    );
    assert!(
        html.contains(r#"id="live-banners" data-live-region"#),
        "{html}"
    );
    // The filter form stays outside each region, so a swap never removes
    // typed text.
    let form_at = html.find("<form").expect("filter form");
    let region_at = html.find(r#"id="live-results""#).expect("region");
    assert!(form_at < region_at, "{html}");
}

#[test]
fn workflow_list_filter_field_echoes_and_carries_the_filter() {
    let field = ListFilterField {
        raw: "attrs.a = 'x' OR attrs.b > 2",
        error: None,
    };
    let html = list_html(&field, true);
    assert!(html.contains(r#"name="filter""#), "{html}");
    assert!(
        html.contains(r#"value="attrs.a = 'x' OR attrs.b &gt; 2""#),
        "{html}"
    );
    assert!(
        html.contains("&filter=attrs.a%20%3D%20%27x%27%20OR%20attrs.b%20%3E%202"),
        "the Next link must keep the filter: {html}"
    );
}

#[test]
fn workflow_list_shows_a_filter_error_inline() {
    let field = ListFilterField {
        raw: "attrs.a = ",
        error: Some("invalid filter: expected a value at byte 10"),
    };
    let html = list_html(&field, false);
    assert!(html.contains("expected a value at byte 10"), "{html}");
    assert!(html.contains(r#"role="alert""#), "{html}");
}

fn detail_html(state: &str, rendered_at_action_url: bool) -> (String, String) {
    let mut execution = stub_execution();
    execution.state = state.to_string();
    let id = execution.id.to_string();
    let blocked = stub_blocked_on();
    let html = render_workflow_detail_live(
        &execution,
        0,
        &[],
        &[],
        &[],
        false,
        &[],
        0,
        &blocked,
        None,
        None,
        None,
        None,
        &WorkflowLogsPanelData::default(),
        &WorkflowActionEcho::default(),
        rendered_at_action_url,
        Some(41),
    )
    .into_string();
    (id, html)
}

#[test]
fn workflow_detail_is_live_while_the_run_is_live() {
    let (id, html) = detail_html("RUNNING", false);
    assert!(
        html.contains(r#"<script src="../assets/live.js" defer></script>"#),
        "{html}"
    );
    assert!(
        html.contains(&format!(
            r#"data-live-stream="../../executions/{id}/events/stream""#
        )),
        "{html}"
    );
    assert!(html.contains(r#"data-live-last-event-id="41""#), "{html}");
    assert!(
        html.contains(&format!(r#"data-live-self="{id}?event_page=0""#)),
        "{html}"
    );
    assert!(
        html.contains(r#"id="live-heading" data-live-region"#),
        "{html}"
    );
    assert!(
        html.contains(r#"id="live-detail" data-live-region"#),
        "{html}"
    );
}

#[test]
fn workflow_detail_is_static_when_the_run_ended_or_after_a_rejected_action() {
    let (_, ended) = detail_html("COMPLETED", false);
    assert!(!ended.contains("<script"), "{ended}");
    assert!(!ended.contains("data-live-stream"), "{ended}");
    // The regions stay, so a live page swaps in the final state.
    assert!(
        ended.contains(r#"id="live-detail" data-live-region"#),
        "{ended}"
    );

    // A rejected action echoes the typed values. A swap must not
    // remove them.
    let (_, echoed) = detail_html("RUNNING", true);
    assert!(!echoed.contains("<script"), "{echoed}");
}

#[tokio::test]
async fn live_script_asset_is_served() {
    use tower::ServiceExt as _;
    let app = harvest_ui_router(crate::api::HarvestApiState::new());
    let response = app
        .oneshot(
            axum::http::Request::builder()
                .uri("/assets/live.js")
                .body(axum::body::Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/javascript; charset=utf-8")
    );
    assert_eq!(
        response
            .headers()
            .get(axum::http::header::X_CONTENT_TYPE_OPTIONS)
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let script = String::from_utf8(body.to_vec()).expect("utf-8");
    assert!(script.contains("data-live-region"));
    assert!(script.contains("Last-Event-ID"));
}

/// The answer form checks the answer grant itself (issue #2972).
///
/// `require_harvest_admin` admits a request with any token principal. So
/// a router mounted with no scope layer must still refuse a `mutate` token.
#[tokio::test]
async fn the_answer_form_refuses_a_mutate_token_principal_by_itself() {
    use tower::ServiceExt as _;
    let app = harvest_ui_router(crate::api::HarvestApiState::new());
    for kind in ["approval", "authorization"] {
        let mut request = axum::http::Request::builder()
            .method("POST")
            .uri(format!(
                "/workflows/00000000-0000-4000-8000-000000000001/agent-answers/{kind}"
            ))
            .header("content-type", "application/x-www-form-urlencoded")
            .header("sec-fetch-site", "same-origin")
            .body(axum::body::Body::from(
                "signal_name=tool_approval%3A0%3A0%3Ac1&payload=%7B%7D",
            ))
            .expect("request");
        request
            .extensions_mut()
            .insert(crate::api_token::TokenPrincipal {
                id: uuid::Uuid::nil(),
                scope: crate::api_token::TokenScope::Mutate,
                tenant: None,
            });
        let response = app.clone().oneshot(request).await.expect("response");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::FORBIDDEN,
            "{kind}"
        );
    }
}
