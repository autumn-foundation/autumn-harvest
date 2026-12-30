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
//!   (a debounced or batched start) ──► the slot of its key
//! POST /workflows/{name}/signal-with-start ──► the live run of the key, if any
//! POST /workflows/{name}/update-with-start ──► else plan_start_shard
//! POST /dags/{name}/trigger ──► pick_for_dag ──► the home slot of the DAG
//! /workflows/{exec}/.., /dags/{name}/runs/{exec}/..
//!                       ──► UNENCODED ──► the control file
//!                       ──► a slot of the set ──► that slot file, if it exists
//!                       ──► any other slot ──► 404
//! /workflows/by-id/{name}/{id}/.. ──► the hash slot, then every file
//! /activities/external/{token}/.. ──► the slot that the token names
//!                       ──► then the control file, then every other slot
//! any other route ──► the control file
//! ```
//!
//! The batch start, MCP, the webhooks, the connectors and the outbox route
//! each start by the same rules, through [`StartFiles`]. A batch start
//! groups its items by slot. See `super::batch`.
//!
//! A read never creates a slot file: it uses a background open. A slot that
//! another host owns answers `421`, the status of the fleet fence. A by-id
//! fan-out that cannot read a slot answers `503`, never a false `404`.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use autumn_harvest::debounce::resolve_debounce_key;
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::shard::{ShardPlacement, ShardRouter};
use autumn_harvest::shard_rules::{
    ResolvedRun, StartPlacementInput, fleet_slot_shards, plan_start_shard, select_resolved_run,
};
use autumn_harvest::types::ShardId;
use autumn_harvest::{ExecutionId, ExternalActivityToken};
use autumn_harvest_sqlite::ExternalHandoffFilter;
use autumn_web::AppState;
use autumn_web::db::fleet::{DatabaseFleet, FleetError};
use autumn_web::error::AutumnError;
use autumn_web::fleet_layout::{FleetDbKey, FleetName};
use autumn_web::reexports::axum;
use serde_json::Value;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::fleet::{HarvestFleet, Placement};
use super::handle::{HarvestSqlite, HarvestSqliteError};
use super::slot_schedules::CarriedSchedules;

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
    /// The control Harvest file. It holds the runs that predate slot mode.
    pub control: PathBuf,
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
            control: control.to_path_buf(),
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
/// `ownership` says that `[database.fleet.ownership]` is set. The slot
/// fleet joins it later, at its start.
///
/// # Errors
///
/// Returns a message for a refused shard count or a fleet that cannot be
/// built.
pub fn build_fleet(
    setup: &SlotSetup,
    ownership: bool,
) -> Result<(DatabaseFleet, Placement), String> {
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
    let occupancy = slot_occupancy(&fleet, &router, &slots, &setup.control, ownership);
    let carried = Arc::new(CarriedSchedules::new(router.clone(), slots.clone()));
    Ok((
        fleet,
        Placement::Slot {
            router,
            slots,
            occupancy,
            carried,
        },
    ))
}

/// The fleet config that `[replication]` reads to install the replication
/// of the slot fleet `fleet`.
///
/// The slot fleet takes `restore_missing` and the ownership of the app
/// fleet section. So a slot file moves between hosts with the app
/// databases of its range.
///
/// # Errors
///
/// Returns a message when the config does not build.
pub fn replication_config(
    fleet: &DatabaseFleet,
    app: Option<&autumn_web::config::DatabaseFleetConfig>,
) -> Result<autumn_web::config::DatabaseFleetConfig, String> {
    let mut config: autumn_web::config::DatabaseFleetConfig =
        serde_json::from_value(serde_json::json!({
            "mode": "slot",
            "root": fleet.root().display().to_string(),
            "max_open": fleet.max_open(),
            "create_on_demand": true,
        }))
        .map_err(|error| format!("harvest.sqlite.slots: {error}"))?;
    if let Some(app) = app {
        config.restore_missing = app.restore_missing;
        config.ownership.clone_from(&app.ownership);
    }
    Ok(config)
}

/// The probe over the files of a slot fleet, for a cross-type
/// continue-as-new.
///
/// The fleet builds it once, and each of its runtimes and the control
/// runtime share it. It reads each slot file and the control file, read
/// only and in sync, as [`other_holder`] reads them for a fork. A slot of
/// another host cannot be read, so the answer is then open, and the run
/// fails closed.
///
/// With `ownership`, the fleet does not know its slots until it joins.
/// The control file runs before that join. So until then, no slot is
/// readable, and a continuation in that window fails closed.
fn slot_occupancy(
    fleet: &DatabaseFleet,
    router: &ShardRouter,
    slots: &[ShardId],
    control: &Path,
    ownership: bool,
) -> Arc<autumn_harvest_sqlite::SlotFileOccupancy> {
    let mut files: Vec<(ShardId, PathBuf)> = slots
        .iter()
        .filter_map(|shard| {
            let key = key_of(slots, *shard)?;
            Some((
                *shard,
                super::fleet::tenant_harvest_file(&fleet.path_of(&key)),
            ))
        })
        .collect();
    files.push((ShardId::UNENCODED, control.to_path_buf()));
    let fleet = fleet.clone();
    let slots = slots.to_vec();
    Arc::new(autumn_harvest_sqlite::SlotFileOccupancy::new(
        router.clone(),
        files,
        move |shard| {
            if shard.is_unencoded() {
                return true;
            }
            if ownership && fleet.ownership().is_none() {
                return false;
            }
            key_of(&slots, shard).is_some_and(|key| fleet.owns(&key))
        },
    ))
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
    /// this host when it is the last process of the volume. The close ships
    /// each file once more, so the replication stops after it.
    pub async fn stop(self) {
        self.fleet.close_all().await;
        if let Some(replication) = self.fleet.replication() {
            replication.stop();
        }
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
///
/// The slot set is in ascending order, so a binary search finds the slot.
/// A probe calls this for each slot of a set of up to 16384 slots.
pub fn key_of(slots: &[ShardId], shard: ShardId) -> Option<FleetDbKey> {
    if slots.binary_search(&shard).is_err() {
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
    /// A signal-with-start or an update-with-start of `workflow_name`. The
    /// body names the workflow id.
    WithStart(String),
    /// A trigger or a patch of the DAG `dag_name`. Each goes to the home
    /// slot file of the DAG, which holds its runs and its schedule row.
    DagHome(String),
    /// A by-id route of the key.
    ById {
        /// The workflow type.
        workflow_name: String,
        /// The business id.
        workflow_id: String,
    },
    /// A route of the schedule `id`.
    Schedule(uuid::Uuid),
    /// A settle or a heartbeat of the external token of a run.
    Token(ExternalActivityToken),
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
        ["workflows", name, "signal-with-start" | "update-with-start"]
            if method == axum::http::Method::POST =>
        {
            SlotRoute::WithStart(decode(name))
        }
        // A Vantage page of one run or one schedule reads its file, as its
        // JSON route does.
        ["workflows" | "executions", id, ..]
        | ["dags", _, "runs", id, ..]
        | ["ui", "workflows", id, ..]
        | ["ui", "dags", _, "runs", id, ..] => id
            .parse::<ExecutionId>()
            .map_or(SlotRoute::Control, SlotRoute::Exec),
        [
            "activities",
            "external",
            token,
            "complete" | "fail" | "heartbeat",
        ] if method == axum::http::Method::POST => token
            .parse::<ExternalActivityToken>()
            .map_or(SlotRoute::Control, SlotRoute::Token),
        ["dags", name, "trigger"] if method == axum::http::Method::POST => {
            SlotRoute::DagHome(decode(name))
        }
        ["dags", name] if method == axum::http::Method::PATCH => SlotRoute::DagHome(decode(name)),
        ["admin" | "ui", "schedules", id, ..] => id
            .parse::<uuid::Uuid>()
            .map_or(SlotRoute::Control, SlotRoute::Schedule),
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

/// The slot of a start of `workflow_name` with the body workflow id and
/// the idempotency key. A keyed start with no workflow id routes by the
/// key, so each start of one key reaches one file, as on Postgres.
pub fn start_slot(
    router: &ShardRouter,
    workflow_name: &str,
    workflow_id: Option<&str>,
    idempotency_key: Option<&str>,
) -> ShardId {
    let input = StartPlacementInput {
        workflow_name,
        workflow_id,
        idempotency_key,
        placement: &ShardPlacement::Auto,
    };
    // An `Auto` placement never fails. The default shard is a safe answer.
    plan_start_shard(router, &input).map_or_else(|_| router.default_shard(), |plan| plan.shard)
}

/// The fields of a start that pick its file.
#[derive(Debug, Clone, Copy, Default)]
pub struct StartRoute<'a> {
    /// The workflow id of the body, if it has one.
    pub workflow_id: Option<&'a str>,
    /// The idempotency key of the start, if it has one.
    pub idempotency_key: Option<&'a str>,
    /// The input that resolves the key of a deferred start.
    pub input: Option<&'a Value>,
}

impl<'a> StartRoute<'a> {
    /// The route of a start with the workflow id `workflow_id` only.
    #[must_use]
    pub const fn by_id(workflow_id: Option<&'a str>) -> Self {
        Self {
            workflow_id,
            idempotency_key: None,
            input: None,
        }
    }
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
    if fleet.slot_placement().is_none() {
        return Ok(ByIdTarget::Found(control.clone()));
    }
    Ok(find_run(fleet, control, workflow_name, workflow_id)
        .await?
        .map_or(ByIdTarget::Absent, |(_, handle)| ByIdTarget::Found(handle)))
}

/// Find the file that holds the schedule `id`.
///
/// The control file goes first, then each slot file. The ids of a slot
/// file name its slot off the default slot, so one file at most holds the
/// id. A slot with no file holds no schedule. The owner of a slot of
/// another host answers the read through the inbox, and the route then
/// serves that slot through a front handle. A slot that cannot be read
/// leaves the answer open, so the route answers `503`, never a false `404`.
/// With no hit, the control file serves the route, and its handler answers
/// the `404`.
///
/// # Errors
///
/// Returns the `503` of an uninspected file.
pub async fn locate_schedule(
    fleet: &HarvestFleet,
    control: &HarvestSqlite,
    id: uuid::Uuid,
) -> Result<HarvestSqlite, AutumnError> {
    let Some((_, slots)) = fleet.slot_placement() else {
        return Ok(control.clone());
    };
    let mut uninspected: Vec<String> = Vec::new();
    match holds_schedule(control, id).await {
        Ok(true) => return Ok(control.clone()),
        Ok(false) => {}
        Err(error) => uninspected.push(format!("control: {error}")),
    }
    for slot in slots {
        let Some(key) = key_of(slots, *slot) else {
            continue;
        };
        // A slot of another host answers through its owner, by the inbox.
        let opened = match fleet.open_existing(&key).await {
            Err(refusal @ HarvestSqliteError::Fleet(FleetError::NotOwner { .. })) => {
                fleet.forward_to_owner(refusal)
            }
            opened => opened,
        };
        match opened {
            Ok(handle) => match holds_schedule(&handle, id).await {
                Ok(true) => return Ok(handle),
                Ok(false) => {}
                Err(error) => uninspected.push(format!("{key}: {error}")),
            },
            Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => {}
            Err(error) => uninspected.push(format!("{key}: {error}")),
        }
    }
    if uninspected.is_empty() {
        return Ok(control.clone());
    }
    Err(AutumnError::service_unavailable_msg(format!(
        "cannot resolve schedule {id} without risking a false 404: these files cannot be \
         read here: {}",
        uninspected.join("; ")
    )))
}

/// A file that a token route reads to find its token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenProbe {
    /// The control file.
    Control,
    /// The file of a slot.
    Slot(FleetDbKey),
}

/// The files that a token route reads for `token`, in order.
///
/// A workflow mints its token on the slot of its run. So the slot that the
/// token names goes first, and a token of a slot run costs one read. The
/// control file goes next: it holds the runs with an `UNENCODED` id. A
/// token of an older build has random bits in place of a slot. So each
/// other slot goes last, as each Postgres shard is read for a token.
pub fn token_probes(slots: &[ShardId], token: ExternalActivityToken) -> Vec<TokenProbe> {
    let named = key_of(slots, token.shard());
    let mut probes = Vec::with_capacity(slots.len() + 1);
    probes.extend(named.clone().map(TokenProbe::Slot));
    probes.push(TokenProbe::Control);
    probes.extend(
        slots
            .iter()
            .filter_map(|slot| key_of(slots, *slot))
            .filter(|key| named.as_ref() != Some(key))
            .map(TokenProbe::Slot),
    );
    probes
}

/// Find the file that holds the external token `token`.
///
/// The files go in the order of [`token_probes`]. A slot with no file holds
/// no token. A standby process has no `control`, so it reads the slot
/// files only. `None` means that no file holds the token and that each
/// file answered. The control file then serves the route, and its handler
/// answers the `404`.
///
/// # Errors
///
/// Returns the `503` of a file that cannot be read, so the route never
/// answers a false `404`.
pub async fn locate_token(
    fleet: &HarvestFleet,
    control: Option<&HarvestSqlite>,
    token: ExternalActivityToken,
) -> Result<Option<HarvestSqlite>, AutumnError> {
    let Some((_, slots)) = fleet.slot_placement() else {
        return Ok(None);
    };
    let mut uninspected: Vec<String> = Vec::new();
    for probe in token_probes(slots, token) {
        let (name, opened) = match probe {
            TokenProbe::Control => match control {
                Some(control) => ("control".to_owned(), Ok(control.clone())),
                None => continue,
            },
            TokenProbe::Slot(key) => (key.to_string(), fleet.open_existing(&key).await),
        };
        match opened {
            Ok(handle) => match holds_token(&handle, token).await {
                Ok(true) => return Ok(Some(handle)),
                Ok(false) => {}
                Err(error) => uninspected.push(format!("{name}: {error}")),
            },
            Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => {}
            Err(error) => uninspected.push(format!("{name}: {error}")),
        }
    }
    if uninspected.is_empty() {
        return Ok(None);
    }
    Err(AutumnError::service_unavailable_msg(format!(
        "cannot resolve external task token {token} without risking a false 404: these \
         files cannot be read here: {}",
        uninspected.join("; ")
    )))
}

/// Whether the file of `handle` holds the external token `token`.
///
/// The probe reads the stored handoff, as the single-file token lookup
/// does. It decodes no input, so an input that does not decode never hides
/// the token.
async fn holds_token(
    handle: &HarvestSqlite,
    token: ExternalActivityToken,
) -> Result<bool, HarvestSqliteError> {
    let filter = ExternalHandoffFilter::new().token(token).limit(1);
    let rows = handle
        .read(move |reader| reader.stored_external_handoffs(&filter))
        .await?;
    Ok(!rows.is_empty())
}

/// Whether the file of `handle` holds the schedule `id`.
async fn holds_schedule(
    handle: &HarvestSqlite,
    id: uuid::Uuid,
) -> Result<bool, HarvestSqliteError> {
    // A front handle sends the read to the driver of the file.
    Ok(super::owned_reads::schedule_file(handle)
        .await?
        .find(id)
        .is_some())
}

/// The winning run of a by-id key and its file, after the fan-out of
/// [`locate`]. `None` when no file holds a run of the key.
///
/// # Errors
///
/// Returns the `503` of an uninspected slot, or a read error.
async fn find_run(
    fleet: &HarvestFleet,
    control: &HarvestSqlite,
    workflow_name: &str,
    workflow_id: &str,
) -> Result<Option<(ResolvedRun, HarvestSqlite)>, AutumnError> {
    let Some((router, slots)) = fleet.slot_placement() else {
        return Ok(None);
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
    Ok(best.and_then(|best| {
        found
            .into_iter()
            .find(|(run, _)| run.exec_id == best.exec_id)
    }))
}

/// What the other files of slot mode hold for a caller-chosen key.
#[derive(Debug)]
pub enum OtherHolder {
    /// No other file holds a run of the key, and every file answered.
    Free,
    /// A run in another file holds the key.
    Held(ExecutionId),
    /// Some files could not be read. The text names them.
    Unchecked(String),
}

/// Check a caller-chosen key of a new run on each file except the file of
/// `source`.
///
/// A fork or a rerun lands on the file of its source. The runtime checks
/// that file under its write lock. A run of the key in another file would
/// then share the key, so this reads the control file and each other slot
/// file. A slot with no file holds no run. A file that cannot be read
/// leaves the answer open, and the caller refuses, as the Postgres fan-out
/// does. The check is a read, not a lock, as on Postgres.
///
/// # Errors
///
/// Returns no error. A failed read is [`OtherHolder::Unchecked`].
pub async fn other_holder(
    fleet: &HarvestFleet,
    control: &HarvestSqlite,
    source: ExecutionId,
    workflow_name: &str,
    workflow_id: &str,
) -> OtherHolder {
    let Some((_, slots)) = fleet.slot_placement() else {
        return OtherHolder::Free;
    };
    let own = exec_target(slots, source);
    let mut unchecked: Vec<String> = Vec::new();
    if !matches!(own, ExecTarget::Control) {
        match control.key_holder(workflow_name, workflow_id).await {
            Ok(Some((holder, _))) => return OtherHolder::Held(holder),
            Ok(None) => {}
            Err(error) => unchecked.push(format!("control: {error}")),
        }
    }
    for shard in slots {
        let Some(key) = key_of(slots, *shard) else {
            continue;
        };
        if matches!(&own, ExecTarget::Slot(own) if *own == key) {
            continue;
        }
        match fleet.open_existing(&key).await {
            Ok(handle) => match handle.key_holder(workflow_name, workflow_id).await {
                Ok(Some((holder, _))) => return OtherHolder::Held(holder),
                Ok(None) => {}
                Err(error) => unchecked.push(format!("{key}: {error}")),
            },
            Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => {}
            Err(error) => unchecked.push(format!("{key}: {error}")),
        }
    }
    if unchecked.is_empty() {
        OtherHolder::Free
    } else {
        OtherHolder::Unchecked(unchecked.join("; "))
    }
}

/// The key that routes a start of `info` with `input`, when the start
/// defers.
///
/// A debounced or a batched start fires later, on the slot of its key, as
/// on Postgres. So each hold of one key lands in one file, and the holds
/// collapse. A start that does not defer routes by its workflow id.
pub fn deferred_key(info: &WorkflowInfo, input: &Value) -> Option<String> {
    let debounce = info
        .debounce
        .as_ref()
        .and_then(|policy| resolve_debounce_key(policy.key_expr, input));
    debounce.or_else(|| {
        info.batch
            .as_ref()
            .and_then(|policy| resolve_debounce_key(&policy.key_expr, input))
    })
}

/// The slot file of `shard`. A request open creates the file.
///
/// # Errors
///
/// Returns the refusal of the fleet, such as `NotOwner` for a slot of
/// another host, or [`HarvestSqliteError::Tenant`] for a slot outside the
/// set.
async fn open_slot(
    fleet: &HarvestFleet,
    slots: &[ShardId],
    shard: ShardId,
) -> Result<HarvestSqlite, HarvestSqliteError> {
    let Some(key) = key_of(slots, shard) else {
        return Err(HarvestSqliteError::Tenant(format!(
            "shard {shard} is not a slot of this deployment"
        )));
    };
    fleet.open(&key).await
}

/// The slot file of `shard`, for a start that planned its slot. A request
/// open creates the file.
///
/// # Errors
///
/// Returns the refusal of the open. See [`open_slot`].
pub async fn start_file_on(
    fleet: &HarvestFleet,
    shard: ShardId,
) -> Result<HarvestSqlite, HarvestSqliteError> {
    let Some((_, slots)) = fleet.slot_placement() else {
        return Err(HarvestSqliteError::Tenant(
            "this deployment runs no slot fleet".to_owned(),
        ));
    };
    open_slot(fleet, slots, shard).await
}

/// The file of a start of `workflow_name`.
///
/// A deferred start routes by its key, when `input` is given. Any other
/// start routes by `plan_start_shard`, as the Postgres start does. An
/// unknown type gets its refusal from the control file, so a refused start
/// creates no slot file.
///
/// # Errors
///
/// Returns the refusal of the open. See [`open_slot`].
pub async fn start_file(
    fleet: &HarvestFleet,
    control: &HarvestSqlite,
    workflow_name: &str,
    route: StartRoute<'_>,
) -> Result<HarvestSqlite, HarvestSqliteError> {
    start_slot_file(fleet, workflow_name, route)
        .await
        .unwrap_or_else(|| Ok(control.clone()))
}

/// The slot file of a start, as [`start_file`] picks it, or `None` when
/// the control file serves the start. A standby process, whose sibling
/// drives the control file, still serves a start of a slot file.
///
/// # Errors
///
/// Returns the refusal of the open. See [`open_slot`].
pub async fn start_slot_file(
    fleet: &HarvestFleet,
    workflow_name: &str,
    route: StartRoute<'_>,
) -> Option<Result<HarvestSqlite, HarvestSqliteError>> {
    let StartRoute {
        workflow_id,
        idempotency_key,
        input,
    } = route;
    let (router, slots) = fleet.slot_placement()?;
    let info = fleet.workflow_info(workflow_name)?;
    // The start handler answers an empty id with `400`.
    if workflow_id == Some("") {
        return None;
    }
    // A keyed start never defers, so its key or its id picks the file, as
    // `plan_start_shard` does on Postgres. A retry after a new deferral
    // policy then reaches the file of its claim.
    let key = input
        .filter(|_| idempotency_key.is_none())
        .and_then(|input| deferred_key(info, input));
    let shard = key.map_or_else(
        || start_slot(router, workflow_name, workflow_id, idempotency_key),
        |key| router.pick_for_new_workflow(workflow_name, &key),
    );
    Some(open_slot(fleet, slots, shard).await)
}

/// The file of a signal-with-start or an update-with-start of the key.
///
/// The live run of the key wins, on any file. The Postgres handler scans
/// each shard for it first, so the call never starts a second run. With no
/// live run, the start goes to the slot of `plan_start_shard`. A terminal
/// run on another slot does not anchor the start, as on Postgres.
///
/// # Errors
///
/// Returns the `503` of a file that cannot be read, or the refusal of the
/// open.
pub async fn with_start_file(
    fleet: &HarvestFleet,
    control: &HarvestSqlite,
    workflow_name: &str,
    workflow_id: &str,
) -> Result<HarvestSqlite, AutumnError> {
    // The handler refuses an unknown type and an empty id.
    if fleet.slot_placement().is_none()
        || !fleet.has_workflow(workflow_name)
        || workflow_id.is_empty()
    {
        return Ok(control.clone());
    }
    if let Some((run, handle)) = find_run(fleet, control, workflow_name, workflow_id).await?
        && !autumn_harvest::erase::is_terminal_state(&run.state)
    {
        return Ok(handle);
    }
    start_file(
        fleet,
        control,
        workflow_name,
        StartRoute::by_id(Some(workflow_id)),
    )
    .await
    .or_else(|refusal| fleet.forward_to_owner(refusal))
    .map_err(super::api::map_error)
}

/// The home file of the DAG `dag_name`: the slot of `pick_for_dag`, as on
/// Postgres. An unknown DAG gets its refusal from the control file.
///
/// # Errors
///
/// Returns the refusal of the open. See [`open_slot`].
pub async fn dag_file(
    fleet: &HarvestFleet,
    control: &HarvestSqlite,
    dag_name: &str,
) -> Result<HarvestSqlite, HarvestSqliteError> {
    let Some((router, slots)) = fleet.slot_placement() else {
        return Ok(control.clone());
    };
    if !fleet.has_dag(dag_name) {
        return Ok(control.clone());
    }
    open_slot(fleet, slots, router.pick_for_dag(dag_name)).await
}

/// The existing home file of the DAG `dag_name`, or `None` before its
/// first run. A read never creates a slot file.
///
/// # Errors
///
/// Returns the refusal of the open, such as `NotOwner`.
pub async fn dag_home(
    fleet: &HarvestFleet,
    dag_name: &str,
) -> Result<Option<HarvestSqlite>, HarvestSqliteError> {
    let Some((router, slots)) = fleet.slot_placement() else {
        return Ok(None);
    };
    let Some(key) = key_of(slots, router.pick_for_dag(dag_name)) else {
        return Ok(None);
    };
    match fleet.open_existing(&key).await {
        Ok(handle) => Ok(Some(handle)),
        Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The existing slot file of the start key `idempotency_key`, for a start
/// that only a replay can serve.
///
/// A start body that does not parse, or that names an empty workflow id,
/// gets a `400` unless its key replays a claim. A keyed start with no
/// usable workflow id claims its key on the slot of the key. So a retry
/// reads that slot, as the Postgres committed-replay probe reads the shard
/// of the key. A slot with no file holds no claim, so `None` sends the
/// start to the control file, which answers the `400`. The read never
/// creates a slot file.
///
/// # Errors
///
/// Returns the refusal of the open, such as `NotOwner`.
pub async fn claim_file(
    fleet: &HarvestFleet,
    workflow_name: &str,
    idempotency_key: &str,
) -> Result<Option<HarvestSqlite>, HarvestSqliteError> {
    let Some((router, slots)) = fleet.slot_placement() else {
        return Ok(None);
    };
    let shard = router.pick_for_idempotency_key(workflow_name, idempotency_key);
    let Some(key) = key_of(slots, shard) else {
        return Ok(None);
    };
    match fleet.open_existing(&key).await {
        Ok(handle) => Ok(Some(handle)),
        Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The file of the run `exec`, with a background open.
///
/// # Errors
///
/// Returns a `404` for a slot outside the set or a slot with no file, and
/// the refusal of the open otherwise.
pub async fn exec_file(
    fleet: &HarvestFleet,
    control: &HarvestSqlite,
    exec: ExecutionId,
) -> Result<HarvestSqlite, AutumnError> {
    exec_slot_file(fleet, exec)
        .await
        .unwrap_or_else(|| Ok(control.clone()))
}

/// The slot file of the run `exec`, as [`exec_file`] finds it, or `None`
/// when the control file holds the run. A standby process serves the runs
/// of a slot file.
///
/// # Errors
///
/// As [`exec_file`].
pub async fn exec_slot_file(
    fleet: &HarvestFleet,
    exec: ExecutionId,
) -> Option<Result<HarvestSqlite, AutumnError>> {
    let (_, slots) = fleet.slot_placement()?;
    Some(match exec_target(slots, exec) {
        ExecTarget::Control => return None,
        ExecTarget::Slot(key) => match fleet.open_existing(&key).await {
            Ok(handle) => Ok(handle),
            Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => Err(
                AutumnError::not_found_msg(format!("workflow execution {exec}")),
            ),
            Err(error) => Err(super::api::map_error(error)),
        },
        ExecTarget::Unknown(shard) => Err(AutumnError::not_found_msg(format!(
            "workflow execution {exec} names shard {shard}, which holds no Harvest file of \
             this deployment"
        ))),
    })
}

/// The slot fleet of a boot. The surfaces that start a run outside the
/// HTTP routes share it: MCP, the webhooks, the connectors and the outbox.
///
/// The boot marks the fleet as expected before it starts the first such
/// surface, and installs the fleet after the slot loops start. A start in
/// between answers `503`, so it never lands on the control file.
#[derive(Clone, Default)]
pub struct SlotCell {
    expected: Arc<AtomicBool>,
    fleet: Arc<OnceLock<HarvestFleet>>,
}

impl SlotCell {
    /// A cell that reads `fleet`, the fleet cell of the boot.
    pub(crate) fn new(fleet: Arc<OnceLock<HarvestFleet>>) -> Self {
        Self {
            expected: Arc::default(),
            fleet,
        }
    }

    /// Mark that this boot runs a slot fleet.
    pub(crate) fn expect(&self) {
        self.expected.store(true, Ordering::Release);
    }

    /// The start files of `control`.
    ///
    /// # Errors
    ///
    /// Returns a `503` while the boot has not installed the expected slot
    /// fleet.
    pub fn files(&self, control: HarvestSqlite) -> Result<StartFiles, AutumnError> {
        let fleet = self.fleet().map_err(super::api::map_error)?;
        Ok(StartFiles { control, fleet })
    }

    /// The slot fleet, or `None` when the boot runs none.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestSqliteError::Tenant`] while the boot has not
    /// installed the expected slot fleet.
    fn fleet(&self) -> Result<Option<HarvestFleet>, HarvestSqliteError> {
        let fleet = self
            .fleet
            .get()
            .filter(|fleet| fleet.slot_placement().is_some())
            .cloned();
        if fleet.is_none() && self.expected.load(Ordering::Acquire) {
            return Err(HarvestSqliteError::Tenant(
                "the harvest slot fleet is not running yet".to_owned(),
            ));
        }
        Ok(fleet)
    }

    /// The file of a start of `workflow_name` on `control` or a slot. See
    /// [`start_file`].
    ///
    /// A slot of another host gets a front handle. The owner applies the
    /// start from the inbox. See [`HarvestFleet::forward_to_owner`].
    ///
    /// # Errors
    ///
    /// Returns the refusal of the open, or the refusal of
    /// [`fleet`](Self::fleet).
    pub async fn start_file(
        &self,
        control: &HarvestSqlite,
        workflow_name: &str,
        route: StartRoute<'_>,
    ) -> Result<HarvestSqlite, HarvestSqliteError> {
        match self.fleet()? {
            Some(fleet) => start_file(&fleet, control, workflow_name, route)
                .await
                .or_else(|refusal| fleet.forward_to_owner(refusal)),
            None => Ok(control.clone()),
        }
    }
}

/// The files that a start surface writes: the control file and, in slot
/// mode, the slot fleet. Without a slot fleet each method answers the
/// control file.
#[derive(Clone)]
pub struct StartFiles {
    control: HarvestSqlite,
    fleet: Option<HarvestFleet>,
}

impl StartFiles {
    /// The file of a start. See [`start_file`].
    ///
    /// A slot of another host gets a front handle. The owner applies the
    /// start from the inbox. See [`HarvestFleet::forward_to_owner`].
    ///
    /// # Errors
    ///
    /// Returns the refusal of the open.
    pub async fn start(
        &self,
        workflow_name: &str,
        route: StartRoute<'_>,
    ) -> Result<HarvestSqlite, AutumnError> {
        match &self.fleet {
            Some(fleet) => start_file(fleet, &self.control, workflow_name, route)
                .await
                .or_else(|refusal| fleet.forward_to_owner(refusal))
                .map_err(super::api::map_error),
            None => Ok(self.control.clone()),
        }
    }

    /// The file of a signal-with-start. See [`with_start_file`].
    ///
    /// # Errors
    ///
    /// Returns the `503` of an unread file, or the refusal of the open.
    pub async fn with_start(
        &self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> Result<HarvestSqlite, AutumnError> {
        match &self.fleet {
            Some(fleet) => with_start_file(fleet, &self.control, workflow_name, workflow_id).await,
            None => Ok(self.control.clone()),
        }
    }

    /// The shard that the audit row of a start on `handle` names, as the
    /// start route names the shard of its file.
    #[cfg(any(feature = "webhooks", feature = "connectors"))]
    pub(super) fn shard_of(&self, handle: &HarvestSqlite) -> i32 {
        super::fanout::shard_of_file(handle, self.fleet.is_some())
    }

    /// The home file of a DAG trigger. See [`dag_file`].
    ///
    /// # Errors
    ///
    /// Returns the refusal of the open.
    pub async fn dag(&self, dag_name: &str) -> Result<HarvestSqlite, AutumnError> {
        match &self.fleet {
            Some(fleet) => dag_file(fleet, &self.control, dag_name)
                .await
                .map_err(super::api::map_error),
            None => Ok(self.control.clone()),
        }
    }

    /// The file of the run named by the path segment `id`. An id that does
    /// not parse goes to the control file, which answers its refusal.
    ///
    /// # Errors
    ///
    /// Returns the `404` or the refusal of [`exec_file`].
    pub async fn exec(&self, id: &str) -> Result<HarvestSqlite, AutumnError> {
        match (&self.fleet, id.parse::<ExecutionId>()) {
            (Some(fleet), Ok(exec)) => exec_file(fleet, &self.control, exec).await,
            _ => Ok(self.control.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The slot set of four slots.
    fn four() -> Vec<ShardId> {
        fleet_slot_shards(4).expect("a slot count")
    }

    fn slot_key(slot: ShardId) -> FleetDbKey {
        FleetDbKey::slot(u16::try_from(slot.as_i32()).expect("a slot")).expect("a slot key")
    }

    #[test]
    fn a_token_route_reads_the_named_slot_then_the_control_file_then_each_other_slot() {
        let slots = four();
        let token = ExternalActivityToken::new_for_shard(slots[2]);
        let mut want = vec![TokenProbe::Slot(slot_key(slots[2])), TokenProbe::Control];
        want.extend(
            [slots[0], slots[1], slots[3]]
                .into_iter()
                .map(|slot| TokenProbe::Slot(slot_key(slot))),
        );
        assert_eq!(token_probes(&slots, token), want);
    }

    #[test]
    fn a_token_off_the_slot_set_reads_the_control_file_first() {
        let slots = four();
        for shard in [ShardId::UNENCODED, ShardId::new(7)] {
            let probes = token_probes(&slots, ExternalActivityToken::new_for_shard(shard));
            assert_eq!(probes.first(), Some(&TokenProbe::Control), "{shard}");
            assert_eq!(probes.len(), slots.len() + 1, "{shard}");
        }
    }

    #[test]
    fn each_token_route_maps_to_its_token() {
        let token = ExternalActivityToken::new_for_shard(ShardId::new(8192));
        let post = axum::http::Method::POST;
        for verb in ["complete", "fail", "heartbeat"] {
            let path = format!("/activities/external/{token}/{verb}");
            assert_eq!(route_of(&post, &path), SlotRoute::Token(token), "{verb}");
        }
        let get = axum::http::Method::GET;
        let path = format!("/activities/external/{token}/complete");
        assert_eq!(route_of(&get, &path), SlotRoute::Control);
        let path = "/activities/external/not-a-token/complete";
        assert_eq!(route_of(&post, path), SlotRoute::Control);
    }

    #[test]
    fn a_dag_trigger_and_a_dag_patch_go_to_the_home_of_the_dag() {
        let home = SlotRoute::DagHome("night ly".to_owned());
        let post = axum::http::Method::POST;
        let patch = axum::http::Method::PATCH;
        assert_eq!(route_of(&post, "/dags/night%20ly/trigger"), home);
        assert_eq!(route_of(&patch, "/dags/night%20ly"), home);
        let get = axum::http::Method::GET;
        assert_eq!(route_of(&get, "/dags/night%20ly"), SlotRoute::Control);
        assert_eq!(route_of(&post, "/dags/night%20ly"), SlotRoute::Control);
    }
}
