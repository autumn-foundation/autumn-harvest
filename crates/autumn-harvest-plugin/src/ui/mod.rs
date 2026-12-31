//! Vantage — an embedded, read-only HTML dashboard for Harvest workflows.
//!
//! Mounts alongside the management API (e.g. `/api/harvest/ui`). Renders a
//! paginated workflow list and a per-workflow detail page showing inputs,
//! outputs, and the full event history. Assets are inlined so the dashboard
//! works in network-restricted environments.
#![allow(clippy::literal_string_with_formatting_args)]

mod archived_history;
mod build_routing;
mod common;
mod dag;
mod dag_render;
mod dead_letters;
mod dead_letters_render;
mod forms;
mod gates;
mod router;
mod schedule_actions;
mod schedule_backfill;
mod schedule_drilldown;
mod schedules;
mod schedules_render;
#[cfg(feature = "stored-dags")]
mod stored_dags;
mod style;
#[cfg(test)]
mod tests;
mod timeline;
mod workers;
mod workers_render;
mod workflow_actions;
mod workflow_detail;
mod workflow_detail_render;
mod workflow_list;
mod workflow_list_render;

use crate::api::KNOWN_WORKFLOW_STATES;

pub(crate) use archived_history::{archived_history_hint_card, render_archived_history_body};
#[cfg(feature = "sqlite")]
pub(crate) use build_routing::{
    BUILD_COMPAT_DECLARE_UI_ROUTE, BUILD_COMPAT_REVOKE_UI_ROUTE, BUILD_POLICY_SET_UI_ROUTE,
    BuildRoutingView, CompatRequest, SetPolicyRequest, build_routing_flash_redirect,
    build_routing_page, retire_redirect, revoked_redirect,
};
#[cfg(feature = "sqlite")]
pub(crate) use common::{
    format_timestamp, json_card, kv, layout, short_id, state_badge, url_encode,
};
#[cfg(feature = "sqlite")]
pub(crate) use dag::{
    DagDetailPage, DagDetailParams, DagRetryCommitForm, DagRetryConfirmParams, DagScheduleState,
    dag_detail_page, dag_detail_relative_url, dag_list_page, render_dag_retry_confirm,
    resolve_dag_run_selection,
};
#[cfg(feature = "sqlite")]
pub(crate) use dag_render::{dag_retry_commit_redirect, dag_retry_default_reason};
#[cfg(feature = "sqlite")]
pub(crate) use dead_letters::{
    DeadLetterPageQuery, decode_dead_letter_rows, page_dead_letter_rows,
    parse_dead_letter_page_query, render_paged_dead_letters,
};
#[cfg(feature = "sqlite")]
pub(crate) use dead_letters_render::{
    dead_letter_summary_params, render_dead_letters_summary_view,
};
#[cfg(feature = "sqlite")]
pub(crate) use forms::{
    BuildRoutingCompatForm, BuildRoutingListParams, BuildRoutingRetireForm,
    BuildRoutingSetPolicyForm, DeadLetterListParams, DeadLetterUiFilters, DeadLetterUiRow,
    ShardDeadLetterResult, ShardWorkerResult, WorkerListParams, WorkflowActionEcho,
    WorkflowAnswerForm, WorkflowCancelForm, WorkflowPauseForm, WorkflowResetForm,
    WorkflowSignalForm, WorkflowTerminateForm, WorkflowTriggerUpdateForm,
};
#[cfg(feature = "sqlite")]
pub(crate) use gates::{GATE_LIFT_UI_ROUTE, GATE_LIST_FROM_LIFT, render_gates_page};
pub use router::harvest_ui_router;
#[cfg(feature = "sqlite")]
pub(crate) use schedule_actions::{
    parse_schedule_bulk_filters, render_schedule_list, schedule_bulk_redirect_to,
    schedule_redirect_from,
};
#[cfg(feature = "sqlite")]
pub(crate) use schedule_backfill::{
    SCHEDULE_BACKFILL_UI_ROUTE, ScheduleBackfillForm, schedule_backfill_form_page,
    schedule_backfill_page,
};
#[cfg(feature = "sqlite")]
pub(crate) use schedule_drilldown::{
    SchedulePreviewUiParams, ScheduleRunsUiParams, parse_schedule_preview_count_query_field,
    render_schedule_preview_page, schedule_runs_page,
};
#[cfg(feature = "sqlite")]
pub(crate) use schedules::{ScheduleBulkParams, ScheduleListParams};
#[cfg(all(feature = "stored-dags", feature = "sqlite"))]
pub(crate) use stored_dags::{
    ScheduleCreate as StoredDagScheduleCreate, routes as stored_dag_ui_routes,
};
#[cfg(feature = "sqlite")]
pub(crate) use style::STYLE;
#[cfg(feature = "sqlite")]
pub(crate) use timeline::render_timeline_body;
#[cfg(feature = "sqlite")]
pub(crate) use workers::{PausedQueueScan, merge_paused_queue_banner_rows, workers_page};
#[cfg(feature = "sqlite")]
pub(crate) use workflow_actions::{
    ANSWER_UI_ROUTE, action_outcome, answer_form_forbidden, answer_form_payload,
    answer_refusal_message, cancel_flash_message, parse_reset_to_event_id, pause_flash_message,
    resume_flash_message, terminate_flash_message, workflow_redirect,
};
#[cfg(feature = "sqlite")]
pub(crate) use workflow_detail_render::render_operator_actions;
#[cfg(feature = "sqlite")]
pub(crate) use workflow_list::live_script;
#[cfg(feature = "sqlite")]
pub(crate) use workflow_list_render::partial_list_banner;

const DEFAULT_PAGE_SIZE: i64 = 25;

const DEFAULT_DLQ_PAGE_SIZE: i64 = 50;

const MAX_PAGE_SIZE: i64 = 200;

const DLQ_BULK_ACTION_LIMIT: usize = autumn_harvest::dlq::MAX_BULK_LIMIT as usize;

/// Default grouping for the DLQ summary view (issue #385).
const DEFAULT_DLQ_SUMMARY_GROUP_BY: &str = "workflow_name,failure_signature";

/// Top-N groups rendered in the DLQ summary view before long-tail rollup.
const DLQ_SUMMARY_GROUP_LIMIT: u32 = 25;

/// Sample dead-letter IDs surfaced per summary group.
const DLQ_SUMMARY_SAMPLES_PER_GROUP: u32 = 3;

const KNOWN_STATES: &[&str] = KNOWN_WORKFLOW_STATES;
