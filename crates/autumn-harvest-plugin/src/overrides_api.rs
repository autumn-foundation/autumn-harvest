//! `GET /admin/overrides`: every operator override in one list (issue #2388).
//!
//! The list has three parts. Schedule overrides (issues #2385 and #2386) live
//! on the shard of their schedule row, so the route reads every pool. The
//! run-default overrides (issue #2387) and the activity default overrides
//! live on the default shard. A pool that cannot be read is named, and the
//! route still answers with the rest.
//!
//! `harvest overrides list` and the count on `GET /admin/config` read this
//! list.

use autumn_harvest::schedule_override::{OverrideSummary, list_overrides};
use autumn_web::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Extension, Json};
use serde::Serialize;

use crate::activity_defaults_api::ActivityDefaultOverrideView;
use crate::api::{HarvestApiState, acquire_conn, map_error};
use crate::run_defaults_api::RunDefaultOverrideView;
use crate::shard_fanout::UnavailableShard;

/// One schedule override, with the shards that hold it.
#[derive(Debug, Clone, Serialize)]
pub struct ScheduleOverrideEntry {
    /// The shards whose pool holds the row. Two shards of one pool share it.
    pub shard_ids: Vec<i32>,
    /// The stored override.
    #[serde(flatten)]
    pub summary: OverrideSummary,
}

/// One run-default override.
#[derive(Debug, Clone, Serialize)]
pub struct RunDefaultOverrideEntry {
    /// The workflow type name. A DAG uses its own name.
    pub workflow_name: String,
    /// The stored override.
    #[serde(flatten)]
    pub stored: RunDefaultOverrideView,
}

/// One activity default override.
#[derive(Debug, Clone, Serialize)]
pub struct ActivityDefaultOverrideEntry {
    /// The activity name.
    pub activity_name: String,
    /// The stored override.
    #[serde(flatten)]
    pub stored: ActivityDefaultOverrideView,
}

/// The body of `GET /admin/overrides`.
#[derive(Debug, Clone, Serialize)]
pub struct OverridesView {
    /// Every schedule override, by kind and name.
    pub schedule_overrides: Vec<ScheduleOverrideEntry>,
    /// Every run-default override, by workflow name.
    pub run_default_overrides: Vec<RunDefaultOverrideEntry>,
    /// Every activity default override, by activity name.
    pub activity_default_overrides: Vec<ActivityDefaultOverrideEntry>,
    /// The shards that the route could not read. Their overrides are absent.
    pub unavailable_shards: Vec<UnavailableShard>,
}

/// The counts that `GET /admin/config` reports.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct OverrideCounts {
    /// The number of schedule overrides.
    pub schedule_overrides: usize,
    /// The number of run-default overrides.
    pub run_default_overrides: usize,
    /// The number of activity default overrides.
    pub activity_default_overrides: usize,
    /// The number of shards that could not be read, so a count may be low.
    pub unavailable_shards: usize,
}

impl OverridesView {
    /// Name `shard_id` as unavailable for `reason`, once.
    ///
    /// A shard that a read already named keeps its first reason. The list
    /// stays sorted by shard id.
    pub fn name_unavailable(&mut self, shard_id: i32, reason: String) {
        if !self
            .unavailable_shards
            .iter()
            .any(|shard| shard.shard_id == shard_id)
        {
            self.unavailable_shards
                .push(UnavailableShard { shard_id, reason });
        }
        self.unavailable_shards.sort_by_key(|shard| shard.shard_id);
    }

    /// The counts of this list.
    #[must_use]
    pub const fn counts(&self) -> OverrideCounts {
        OverrideCounts {
            schedule_overrides: self.schedule_overrides.len(),
            run_default_overrides: self.run_default_overrides.len(),
            activity_default_overrides: self.activity_default_overrides.len(),
            unavailable_shards: self.unavailable_shards.len(),
        }
    }
}

/// The run-default list of `GET /admin/overrides`, by workflow name.
///
/// Both backends build the list with this step, so the entries cannot
/// drift.
#[must_use]
pub fn run_default_entries(
    rows: Vec<autumn_harvest::run_defaults::RunDefaultOverride>,
) -> Vec<RunDefaultOverrideEntry> {
    let mut entries: Vec<RunDefaultOverrideEntry> = rows
        .into_iter()
        .map(|stored| RunDefaultOverrideEntry {
            workflow_name: stored.workflow_name.clone(),
            stored: stored.into(),
        })
        .collect();
    entries.sort_by(|a, b| a.workflow_name.cmp(&b.workflow_name));
    entries
}

/// The activity default list of `GET /admin/overrides`, by activity name.
///
/// Both backends build the list with this step, so the entries cannot
/// drift.
#[must_use]
pub fn activity_default_entries(
    rows: Vec<autumn_harvest::activity_defaults::ActivityDefaultOverride>,
) -> Vec<ActivityDefaultOverrideEntry> {
    let mut entries: Vec<ActivityDefaultOverrideEntry> = rows
        .into_iter()
        .map(|stored| ActivityDefaultOverrideEntry {
            activity_name: stored.activity_name.clone(),
            stored: stored.into(),
        })
        .collect();
    entries.sort_by(|a, b| a.activity_name.cmp(&b.activity_name));
    entries
}

/// Read every override.
///
/// Each pool is read once. A failed pool names each of its shards in
/// `unavailable_shards`.
///
/// # Errors
///
/// Returns an error only when the runtime has no storage pool.
pub async fn collect_overrides(api_state: &HarvestApiState) -> Result<OverridesView, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut view = OverridesView {
        schedule_overrides: Vec::new(),
        run_default_overrides: Vec::new(),
        activity_default_overrides: Vec::new(),
        unavailable_shards: Vec::new(),
    };
    for (shard_pool, shards) in pool.sharded_pool().pool_groups() {
        let shard_ids: Vec<i32> = shards.iter().map(|shard| shard.as_i32()).collect();
        let listed = match acquire_conn(shard_pool).await {
            Ok(mut conn) => list_overrides(&mut conn)
                .await
                .map_err(|error| error.to_string()),
            Err(error) => Err(error.to_string()),
        };
        match listed {
            Ok(rows) => view
                .schedule_overrides
                .extend(rows.into_iter().map(|summary| ScheduleOverrideEntry {
                    shard_ids: shard_ids.clone(),
                    summary,
                })),
            Err(reason) => view
                .unavailable_shards
                .extend(shard_ids.iter().map(|&shard_id| UnavailableShard {
                    shard_id,
                    reason: reason.clone(),
                })),
        }
    }
    view.schedule_overrides.sort_by(|a, b| {
        (&a.summary.kind, &a.summary.name, &a.shard_ids).cmp(&(
            &b.summary.kind,
            &b.summary.name,
            &b.shard_ids,
        ))
    });

    let default_shard = pool.sharded_pool().default_shard().as_i32();
    let loaded = match acquire_conn(pool.default_pool()).await {
        Ok(mut conn) => {
            let workflows = autumn_harvest::run_defaults::load_run_default_overrides(&mut conn)
                .await
                .map_err(|error| error.to_string());
            let activities =
                autumn_harvest::activity_defaults::load_activity_default_overrides(&mut conn)
                    .await
                    .map_err(|error| error.to_string());
            (workflows, activities)
        }
        Err(error) => (Err(error.to_string()), Err(error.to_string())),
    };
    let mut default_failure = None;
    match loaded.0 {
        Ok(rows) => view.run_default_overrides = run_default_entries(rows),
        Err(reason) => default_failure = Some(reason),
    }
    match loaded.1 {
        Ok(rows) => view.activity_default_overrides = activity_default_entries(rows),
        Err(reason) => {
            default_failure.get_or_insert(reason);
        }
    }
    if let Some(reason) = default_failure {
        view.name_unavailable(default_shard, reason);
    }
    view.unavailable_shards.sort_by_key(|shard| shard.shard_id);
    Ok(view)
}

/// `GET /admin/overrides`.
pub async fn get_overrides(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<OverridesView>, AutumnError> {
    collect_overrides(&api_state).await.map(Json)
}
