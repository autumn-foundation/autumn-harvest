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
pub(crate) use common::{format_timestamp, json_card, kv, short_id, state_badge, url_encode};
pub use router::harvest_ui_router;
#[cfg(feature = "sqlite")]
pub(crate) use style::STYLE;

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
