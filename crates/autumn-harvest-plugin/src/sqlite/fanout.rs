//! The shard of each Harvest file, for fan-out reads and admin writes.
//!
//! A Postgres read that spans the shards reads each shard and names each
//! row by its shard. This module gives the SQLite files the same shape:
//!
//! ```text
//! one Harvest file ───────────► shard 0
//! a tenant file ──────────────► shard 0, one file per tenant
//! slot mode: each slot file ──► the shard of its slot
//!            the control file ► shard 0xFFFF, the shard of UNENCODED ids
//! ```
//!
//! A request that a tenant route or a slot route scopes to one file reads
//! that file only. A slot with no file holds no row, so a read counts it as
//! read. A read never creates a slot file. A slot that this process cannot
//! open, such as a slot of another host, is an unavailable shard. A fan-out
//! read then answers `partial`, as on Postgres.
//!
//! An admin write with no shard scope, such as a queue pause, reaches each
//! file. It creates a missing slot file, so a run that lands on that slot
//! later sees the hold. A slot that it cannot open is a failed shard.

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Display;
use std::future::Future;

use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{ExecutionPage, ExecutionSummary, ListCursor};
use autumn_web::db::fleet::FleetError;
use autumn_web::error::AutumnError;
use autumn_web::fleet_layout::FleetDbKey;

use super::api::{ApiState, map_error};
use super::{HarvestFleet, HarvestSqlite, HarvestSqliteError};
use crate::shard_fanout::ShardObservation;

/// The shard of a lone Harvest file, and of a tenant file.
pub(super) const FILE_SHARD: i32 = 0;

/// The shard of the control file in slot mode. It holds the runs with an
/// `UNENCODED` id, and this is the shard that such an id names.
pub(super) const CONTROL_SHARD: i32 = ShardId::UNENCODED.as_i32();

/// One file of a fan-out, by its shard.
pub(super) struct ShardFile {
    /// The shard of the file.
    pub(super) shard_id: i32,
    /// The open file. `None` is a slot with no file, which holds no row.
    pub(super) file: Result<Option<HarvestSqlite>, HarvestSqliteError>,
}

/// The slot fleet of `state`, in slot mode only.
fn slot_fleet(state: &ApiState) -> Option<&HarvestFleet> {
    state
        .fleet
        .get()
        .filter(|fleet| fleet.slot_placement().is_some())
}

/// The shard of the file of `handle`.
pub(super) fn shard_of(state: &ApiState, handle: &HarvestSqlite) -> i32 {
    match handle.tenant() {
        Some(FleetDbKey::Slot(slot)) => i32::from(*slot),
        None if slot_fleet(state).is_some() => CONTROL_SHARD,
        Some(FleetDbKey::Tenant { .. }) | None => FILE_SHARD,
    }
}

/// The shard of the file that serves the request: the file of a tenant
/// route or a slot route, else the control file.
pub(super) fn request_shard(state: &ApiState) -> i32 {
    super::api::request_file().map_or_else(
        || {
            if slot_fleet(state).is_some() {
                CONTROL_SHARD
            } else {
                FILE_SHARD
            }
        },
        |handle| shard_of(state, &handle),
    )
}

/// The shards that a fan-out of the request reads, in ascending order.
pub(super) fn expected(state: &ApiState) -> Vec<i32> {
    if let Some(handle) = super::api::request_file() {
        return vec![shard_of(state, &handle)];
    }
    slot_fleet(state)
        .and_then(HarvestFleet::slot_placement)
        .map_or_else(
            || vec![FILE_SHARD],
            |(_, slots)| {
                slots
                    .iter()
                    .map(|slot| slot.as_i32())
                    .chain([CONTROL_SHARD])
                    .collect()
            },
        )
}

/// The fleet key of the slot `shard`, when it is a slot of the set.
fn slot_key(fleet: &HarvestFleet, shard: i32) -> Option<FleetDbKey> {
    let (_, slots) = fleet.slot_placement()?;
    super::slots::key_of(slots, ShardId::new(shard))
}

/// Open the file of `shard`. `create` opens a slot with a request open,
/// which creates a missing file. Otherwise a missing slot file is `None`.
async fn open(
    state: &ApiState,
    shard: i32,
    create: bool,
) -> Option<Result<Option<HarvestSqlite>, HarvestSqliteError>> {
    if let Some(handle) = super::api::request_file() {
        return (shard_of(state, &handle) == shard).then_some(Ok(Some(handle)));
    }
    let Some(fleet) = slot_fleet(state) else {
        return (shard == FILE_SHARD).then(|| control(state));
    };
    if shard == CONTROL_SHARD {
        return Some(control(state));
    }
    let key = slot_key(fleet, shard)?;
    let opened = if create {
        fleet.open(&key).await.map(Some)
    } else {
        match fleet.open_existing(&key).await {
            Ok(handle) => Ok(Some(handle)),
            Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => Ok(None),
            Err(error) => Err(error),
        }
    };
    Some(opened)
}

/// The control file, as a fan-out sees it.
fn control(state: &ApiState) -> Result<Option<HarvestSqlite>, HarvestSqliteError> {
    state
        .handle
        .get()
        .cloned()
        .map(Some)
        .ok_or(HarvestSqliteError::Stopped)
}

/// Every file of a fan-out of the request, in ascending shard order.
pub(super) async fn files(state: &ApiState, create: bool) -> Vec<ShardFile> {
    let mut files = Vec::new();
    for shard_id in expected(state) {
        if let Some(file) = open(state, shard_id, create).await {
            files.push(ShardFile { shard_id, file });
        }
    }
    files
}

/// The file of the shard scope `shard`, or `None` for a shard that no file
/// of the request serves.
pub(super) async fn file_of(state: &ApiState, shard: i32, create: bool) -> Option<ShardFile> {
    open(state, shard, create).await.map(|file| ShardFile {
        shard_id: shard,
        file,
    })
}

/// The files of an admin write: the file of `scope`, or every file. A
/// scope that no file serves is the Postgres `400`.
///
/// # Errors
///
/// Returns the `400` of an unknown shard.
pub(super) async fn write_targets(
    state: &ApiState,
    scope: Option<i32>,
) -> Result<Vec<ShardFile>, AutumnError> {
    match scope {
        None => Ok(files(state, true).await),
        Some(shard) => file_of(state, shard, true)
            .await
            .map(|file| vec![file])
            .ok_or_else(|| AutumnError::bad_request_msg(format!("unknown shard_id {shard}"))),
    }
}

/// Read each file into one observation of its shard.
///
/// A failed open or a failed read is an unavailable shard. A slot with no
/// file is a read shard with no row.
pub(super) async fn observe<R, F, Fut, E>(state: &ApiState, mut read: F) -> Vec<ShardObservation<R>>
where
    F: FnMut(i32, HarvestSqlite) -> Fut,
    Fut: Future<Output = Result<Vec<R>, E>>,
    E: Display,
{
    let mut observations = Vec::new();
    for ShardFile { shard_id, file } in files(state, false).await {
        let (rows, error) = match file {
            Ok(Some(handle)) => match read(shard_id, handle).await {
                Ok(rows) => (rows, None),
                Err(error) => (Vec::new(), Some(error.to_string())),
            },
            Ok(None) => (Vec::new(), None),
            Err(error) => (Vec::new(), Some(error.to_string())),
        };
        observations.push(ShardObservation {
            shard_id,
            rows,
            error,
        });
    }
    observations
}

/// Read each file and keep the rows of every shard. The first failed open
/// or read fails the whole read, as the Postgres route of a plain list
/// does.
///
/// # Errors
///
/// Returns the error of the first file that fails.
pub(super) async fn gather<R, F, Fut>(state: &ApiState, mut read: F) -> Result<Vec<R>, AutumnError>
where
    F: FnMut(i32, HarvestSqlite) -> Fut,
    Fut: Future<Output = Result<Vec<R>, AutumnError>>,
{
    let mut rows = Vec::new();
    for ShardFile { shard_id, file } in files(state, false).await {
        if let Some(handle) = file.map_err(map_error)? {
            rows.extend(read(shard_id, handle).await?);
        }
    }
    Ok(rows)
}

/// The cursor of a fan-out list: `shard:position` for each file that a
/// page read from, joined by commas. A file that the cursor does not name
/// reads from its newest row.
pub(super) fn parse_positions(raw: &str) -> Option<BTreeMap<i32, ListCursor>> {
    raw.split(',')
        .map(|entry| {
            let (shard, position) = entry.split_once(':')?;
            Some((
                shard.trim().parse().ok()?,
                ListCursor::from_raw(position.trim().parse().ok()?),
            ))
        })
        .collect()
}

/// The text of a fan-out list cursor. See [`parse_positions`].
fn encode_positions(positions: &BTreeMap<i32, ListCursor>) -> String {
    positions
        .iter()
        .map(|(shard, position)| format!("{shard}:{}", position.raw()))
        .collect::<Vec<_>>()
        .join(",")
}

/// The newest `size` rows of the pages of each file, and the cursor of the
/// next page.
///
/// The merge takes the newest head row of the pages each time. So it keeps
/// the order of each file, and the position of a file is its last row taken.
/// A file that gave no row keeps its old position. The next page exists
/// when a page has a row left, or when a file has rows past its page.
pub(super) fn merge_pages(
    pages: Vec<(i32, ExecutionPage)>,
    mut positions: BTreeMap<i32, ListCursor>,
    size: usize,
) -> (Vec<ExecutionSummary>, Option<String>) {
    let mut heads: Vec<(i32, VecDeque<ExecutionSummary>, bool)> = pages
        .into_iter()
        .map(|(shard, page)| (shard, page.executions.into(), page.next.is_some()))
        .collect();
    let key = |row: &ExecutionSummary| {
        (
            row.started_at.value().copied(),
            row.exec_id.value().cloned(),
        )
    };
    let mut rows = Vec::new();
    while rows.len() < size {
        let newest = heads
            .iter_mut()
            .filter(|(_, rows, _)| !rows.is_empty())
            .max_by(|(_, a, _), (_, b, _)| key(&a[0]).cmp(&key(&b[0])));
        let Some((shard, page, _)) = newest else {
            break;
        };
        let Some(row) = page.pop_front() else {
            break;
        };
        positions.insert(*shard, row.cursor);
        rows.push(row);
    }
    let more = heads
        .iter()
        .any(|(_, rows, more)| !rows.is_empty() || *more);
    (rows, more.then(|| encode_positions(&positions)))
}
