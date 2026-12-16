//! Slot mode: one Harvest file for each slot of the named fleet `harvest`.
//!
//! `HarvestPlugin::sqlite_slots(n)` or `[harvest.sqlite.slots]` spreads the
//! runs of one app over `n` slot files. The slot set is evenly spaced over
//! the fleet slot space, so each ownership range gets its share. The core
//! shard router places a run on a slot, as it places a run on a Postgres
//! shard. Each id that a slot file mints encodes its slot.
//!
//! ```text
//! POST /workflows/{name}/start ──► plan_start_shard ──► open the slot (create)
//! /workflows/{exec}/..  ──► UNENCODED ──► the control file
//!                       ──► a slot of the set ──► that slot file, if it exists
//!                       ──► any other slot ──► 404
//! /workflows/by-id/{name}/{id}/.. ──► the hash slot, then every file
//! any other route ──► the control file
//! ```
//!
//! A read never creates a slot file: it uses a background open. A slot that
//! another host owns answers `421`, the status of the fleet fence. A by-id
//! fan-out that cannot read a slot answers `503`, never a false `404`.

use std::path::{Path, PathBuf};

use autumn_harvest::ExecutionId;
use autumn_harvest::shard::{ShardPlacement, ShardRouter};
use autumn_harvest::shard_rules::{
    ResolvedRun, StartPlacementInput, fleet_slot_shards, plan_start_shard, select_resolved_run,
};
use autumn_harvest::types::ShardId;
use autumn_web::AppState;
use autumn_web::db::fleet::{DatabaseFleet, FleetError};
use autumn_web::error::AutumnError;
use autumn_web::fleet_layout::{FleetDbKey, FleetName};
use autumn_web::reexports::axum;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::fleet::{HarvestFleet, Placement};
use super::handle::{HarvestSqlite, HarvestSqliteError};

/// The name of the slot fleet. Its replica keys and its logs carry it.
pub const SLOT_FLEET_NAME: &str = "harvest";

/// The slot mode of one boot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotSetup {
    /// The slot count, a power of two.
    pub shard_count: u32,
    /// The root directory of the slot fleet.
    pub root: PathBuf,
    /// The most slot files open at one time.
    pub max_open: usize,
    /// How long an unused slot file stays open. Zero keeps it open.
    pub idle_close_secs: u64,
}

impl SlotSetup {
    /// The slot mode of the config and the code, or `None` when neither
    /// sets a shard count. The config wins over the code.
    pub fn resolve(
        config: &crate::config::HarvestSqliteSlotsConfig,
        code: Option<u32>,
        control: &Path,
    ) -> Option<Self> {
        let shard_count = config.shard_count.or(code)?;
        let root = config
            .root
            .as_ref()
            .map_or_else(|| default_root(control), PathBuf::from);
        Some(Self {
            shard_count,
            root,
            max_open: config.max_open,
            idle_close_secs: config.idle_close_secs,
        })
    }
}

/// The default root of the slot fleet: `app.harvest.db` gives
/// `app.harvest-slots`, in the same directory.
pub fn default_root(control: &Path) -> PathBuf {
    let stem = control.file_stem().map_or_else(
        || "harvest".into(),
        |stem| stem.to_string_lossy().into_owned(),
    );
    control.with_file_name(format!("{stem}-slots"))
}

/// The router over `slots`. Every slot is writable, and the first slot is
/// the default shard.
pub fn slot_router(slots: &[ShardId]) -> ShardRouter {
    ShardRouter::new(slots.to_vec(), slots.to_vec(), slots[0])
}

/// The named slot fleet of `setup`, with its placement.
///
/// # Errors
///
/// Returns a message for a refused shard count or a fleet that cannot be
/// built.
pub fn build_fleet(setup: &SlotSetup) -> Result<(DatabaseFleet, Placement), String> {
    let slots = fleet_slot_shards(setup.shard_count)
        .map_err(|error| format!("harvest.sqlite.slots.{error}"))?;
    // The fleet slot count and the Harvest slot count must agree, or a slot
    // id would name no fleet database.
    debug_assert_eq!(
        autumn_harvest::shard_rules::FLEET_SLOT_COUNT,
        u32::from(autumn_web::config::SLOT_COUNT)
    );
    let config: autumn_web::config::DatabaseFleetConfig =
        serde_json::from_value(serde_json::json!({
            "mode": "slot",
            "root": setup.root.display().to_string(),
            "max_open": setup.max_open,
            "idle_close_secs": setup.idle_close_secs,
            "create_on_demand": true,
        }))
        .map_err(|error| format!("harvest.sqlite.slots: {error}"))?;
    let name = FleetName::parse(SLOT_FLEET_NAME).map_err(|error| error.to_string())?;
    let fleet = DatabaseFleet::builder(config)
        .name(name)
        .build()
        .map_err(|error| format!("harvest.sqlite.slots: {error}"))?;
    let router = slot_router(&slots);
    Ok((fleet, Placement::Slot { router, slots }))
}

/// The loops of the slot fleet: its idle close and its ownership renew.
pub struct SlotLoops {
    fleet: DatabaseFleet,
    stop: CancellationToken,
    tasks: Vec<JoinHandle<()>>,
}

impl SlotLoops {
    /// Join the slot ownership of the app, when `[database.fleet.ownership]`
    /// sets one, and start the loops of `fleet`.
    ///
    /// The slot fleet then has the owner, the ranges and the epoch of the
    /// app fleet. So a slot moves between hosts with the app databases of
    /// its range.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the join, as text.
    pub async fn start(state: &AppState, fleet: &DatabaseFleet) -> Result<Self, String> {
        let stop = CancellationToken::new();
        let mut tasks = vec![fleet.spawn_maintenance(stop.clone())];
        let ownership = state
            .config()
            .database
            .fleet
            .and_then(|config| config.ownership);
        if let Some(ownership) = ownership {
            autumn_web::fleet::join_ownership(state, fleet, &ownership)
                .await
                .map_err(|error| error.to_string())?;
            tasks.push(fleet.spawn_ownership(stop.clone()));
        }
        Ok(Self {
            fleet: fleet.clone(),
            stop,
            tasks,
        })
    }

    /// Close every slot file, stop the loops, then release the ranges of
    /// this host when it is the last process of the volume.
    pub async fn stop(self) {
        self.fleet.close_all().await;
        self.stop.cancel();
        for task in self.tasks {
            if task.await.is_err() {
                tracing::warn!("a loop of the harvest slot fleet did not stop cleanly");
            }
        }
        if self.fleet.release_ownership().await {
            tracing::info!("the harvest slot fleet released its slot ranges");
        }
    }
}

/// The fleet key of `shard`, when it is a slot of the set.
pub fn key_of(slots: &[ShardId], shard: ShardId) -> Option<FleetDbKey> {
    if !slots.contains(&shard) {
        return None;
    }
    u16::try_from(shard.as_i32())
        .ok()
        .and_then(|slot| FleetDbKey::slot(slot).ok())
}

/// The file that a route reads, from its method and its path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotRoute {
    /// The control file.
    Control,
    /// The file of the run `exec`.
    Exec(ExecutionId),
    /// A start of `workflow_name`. The body names the workflow id.
    Start(String),
    /// A by-id route of the key.
    ById {
        /// The workflow type.
        workflow_name: String,
        /// The business id.
        workflow_id: String,
    },
}

/// The route of a request to the core path `path`.
pub fn route_of(method: &axum::http::Method, path: &str) -> SlotRoute {
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    match segments.as_slice() {
        ["workflows", "by-id", name, id, ..] if !id.is_empty() => SlotRoute::ById {
            workflow_name: decode(name),
            workflow_id: decode(id),
        },
        ["workflows", name, "start"] if method == axum::http::Method::POST => {
            SlotRoute::Start(decode(name))
        }
        ["workflows", id, ..] => id
            .parse::<ExecutionId>()
            .map_or(SlotRoute::Control, SlotRoute::Exec),
        _ => SlotRoute::Control,
    }
}

/// A path segment with its percent escapes decoded.
fn decode(segment: &str) -> String {
    percent_encoding::percent_decode_str(segment)
        .decode_utf8_lossy()
        .into_owned()
}

/// Where the route of an exec id goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecTarget {
    /// An `UNENCODED` id: the control file holds it.
    Control,
    /// The slot file of the id.
    Slot(FleetDbKey),
    /// A slot outside the set: no file holds the run.
    Unknown(ShardId),
}

/// The file of the run `exec`.
pub fn exec_target(slots: &[ShardId], exec: ExecutionId) -> ExecTarget {
    let shard = exec.shard();
    if shard.is_unencoded() {
        return ExecTarget::Control;
    }
    key_of(slots, shard).map_or(ExecTarget::Unknown(shard), ExecTarget::Slot)
}

/// The slot of a start of `workflow_name` with the body workflow id.
pub fn start_slot(router: &ShardRouter, workflow_name: &str, workflow_id: Option<&str>) -> ShardId {
    let input = StartPlacementInput {
        workflow_name,
        workflow_id,
        idempotency_key: None,
        placement: &ShardPlacement::Auto,
    };
    // An `Auto` placement never fails. The default shard is a safe answer.
    plan_start_shard(router, &input).map_or_else(|_| router.default_shard(), |plan| plan.shard)
}

/// The file that holds the run of a by-id key, after a fan-out.
pub enum ByIdTarget {
    /// The file of the winning run.
    Found(HarvestSqlite),
    /// No file holds a run of the key, and every file answered.
    Absent,
}

/// Find the file of the run that a by-id route acts on.
///
/// The hash slot goes first. A live run there wins at once, because a key
/// has at most one live run. Otherwise the fan-out reads the control file
/// and every slot, and ranks the runs with `select_resolved_run`, as the
/// Postgres fan-out ranks its shards. A slot with no file holds no run. A
/// slot that cannot be read leaves the answer open, so the route answers
/// `503`, unless a live run already won.
///
/// # Errors
///
/// Returns the `503` of an uninspected slot, or a read error.
pub async fn locate(
    fleet: &HarvestFleet,
    control: &HarvestSqlite,
    workflow_name: &str,
    workflow_id: &str,
) -> Result<ByIdTarget, AutumnError> {
    let Some((router, slots)) = fleet.slot_placement() else {
        return Ok(ByIdTarget::Found(control.clone()));
    };
    let hash = router.pick_for_new_workflow(workflow_name, workflow_id);
    let mut order: Vec<ShardId> = vec![hash];
    order.extend(slots.iter().copied().filter(|slot| *slot != hash));
    let mut found: Vec<(ResolvedRun, HarvestSqlite)> = Vec::new();
    let mut uninspected: Vec<String> = Vec::new();
    let read = |handle: HarvestSqlite| async move {
        let run = handle.resolved_run(workflow_name, workflow_id).await;
        (run, handle)
    };
    for shard in order {
        let Some(key) = key_of(slots, shard) else {
            continue;
        };
        match fleet.open_existing(&key).await {
            Ok(handle) => match read(handle).await {
                (Ok(Some(run)), handle) => {
                    let live = !autumn_harvest::erase::is_terminal_state(&run.state);
                    found.push((run, handle));
                    if live && shard == hash {
                        break;
                    }
                }
                (Ok(None), _) => {}
                (Err(error), _) => uninspected.push(format!("{key}: {error}")),
            },
            Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => {}
            Err(error) => uninspected.push(format!("{key}: {error}")),
        }
    }
    let hash_live = found
        .first()
        .is_some_and(|(run, _)| !autumn_harvest::erase::is_terminal_state(&run.state));
    if !hash_live {
        match read(control.clone()).await {
            (Ok(Some(run)), handle) => found.push((run, handle)),
            (Ok(None), _) => {}
            (Err(error), _) => uninspected.push(format!("control: {error}")),
        }
    }
    let best = select_resolved_run(found.iter().map(|(run, _)| run.clone()).collect());
    let live = best
        .as_ref()
        .is_some_and(|run| !autumn_harvest::erase::is_terminal_state(&run.state));
    if !live && !uninspected.is_empty() {
        return Err(AutumnError::service_unavailable_msg(format!(
            "cannot resolve (workflow_name={workflow_name}, workflow_id={workflow_id}) without \
             risking a false 404: these files cannot be read here: {}",
            uninspected.join("; ")
        )));
    }
    Ok(best
        .and_then(|best| {
            found
                .into_iter()
                .find(|(run, _)| run.exec_id == best.exec_id)
                .map(|(_, handle)| ByIdTarget::Found(handle))
        })
        .unwrap_or(ByIdTarget::Absent))
}
