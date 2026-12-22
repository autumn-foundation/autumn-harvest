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

/// The open of one fan-out file, and the slot key to close after its
/// read. The key is set only when this open opened the file.
type Opened = (
    Result<Option<HarvestSqlite>, HarvestSqliteError>,
    Option<FleetDbKey>,
);

/// Open the file of `shard`. `create` opens a slot with a request open,
/// which creates a missing file. Otherwise a missing slot file is `None`.
async fn open(state: &ApiState, shard: i32, create: bool) -> Option<Opened> {
    if let Some(handle) = super::api::request_file() {
        return (shard_of(state, &handle) == shard).then_some((Ok(Some(handle)), None));
    }
    let Some(fleet) = slot_fleet(state) else {
        return (shard == FILE_SHARD).then(|| (control(state), None));
    };
    if shard == CONTROL_SHARD {
        return Some((control(state), None));
    }
    let key = slot_key(fleet, shard)?;
    if create {
        return Some((fleet.open(&key).await.map(Some), None));
    }
    Some(match fleet.open_existing_tracked(&key).await {
        Ok((handle, opened)) => (Ok(Some(handle)), opened.then_some(key)),
        Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => (Ok(None), None),
        Err(error) => (Err(error), None),
    })
}

/// Close the slot file `opened` that a fan-out opened, and wait for the
/// close. A request that uses the file meanwhile keeps it open.
async fn close(state: &ApiState, opened: Option<FleetDbKey>) {
    if let (Some(key), Some(fleet)) = (opened, slot_fleet(state)) {
        fleet.close_background(&key).await;
    }
}

/// As [`close`], but it does not wait. A drop calls it.
fn release(state: &ApiState, opened: Option<FleetDbKey>) {
    if let (Some(key), Some(fleet)) = (opened, slot_fleet(state)) {
        fleet.release_background(&key);
    }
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

/// The files of a fan-out, one at a time, in ascending shard order.
///
/// Each step opens the next file only. It first closes the file that the
/// last step opened, so drop each [`ShardFile`] before the next step. A
/// fan-out then never holds more than one file of its own. So a deployment
/// with more slot files than `max_open` reads in full. A file that was
/// open before the fan-out stays open.
pub(super) struct FanOut<'a> {
    state: &'a ApiState,
    shards: std::vec::IntoIter<i32>,
    create: bool,
    /// The slot file that the last step opened, to close at the next step.
    opened: Option<FleetDbKey>,
}

impl FanOut<'_> {
    /// The next file, or `None` after the last one.
    pub(super) async fn next(&mut self) -> Option<ShardFile> {
        close(self.state, self.opened.take()).await;
        for shard_id in self.shards.by_ref() {
            if let Some((file, opened)) = open(self.state, shard_id, self.create).await {
                self.opened = opened;
                return Some(ShardFile { shard_id, file });
            }
        }
        None
    }
}

impl Drop for FanOut<'_> {
    /// A fan-out that stops early still closes the file that it opened.
    fn drop(&mut self) {
        release(self.state, self.opened.take());
    }
}

/// Every file of a fan-out of the request, in ascending shard order. See
/// [`FanOut`].
pub(super) fn files(state: &ApiState, create: bool) -> FanOut<'_> {
    FanOut {
        state,
        shards: expected(state).into_iter(),
        create,
        opened: None,
    }
}

/// The files of an admin write: the file of `scope`, or every file. A
/// scope that no file serves is the Postgres `400`.
///
/// # Errors
///
/// Returns the `400` of an unknown shard.
pub(super) fn write_targets(
    state: &ApiState,
    scope: Option<i32>,
) -> Result<FanOut<'_>, AutumnError> {
    let mut targets = files(state, true);
    if let Some(shard) = scope {
        if !expected(state).contains(&shard) {
            return Err(AutumnError::bad_request_msg(format!(
                "unknown shard_id {shard}"
            )));
        }
        targets.shards = vec![shard].into_iter();
    }
    Ok(targets)
}

/// The one open file of a reader that visits the shards in any order.
///
/// It keeps the last file open. A read of another shard closes that file
/// first, so the reader never holds more than one file of its own.
pub(super) struct OneFile<'a> {
    state: &'a ApiState,
    held: tokio::sync::Mutex<Option<(i32, HarvestSqlite, Option<FleetDbKey>)>>,
}

impl<'a> OneFile<'a> {
    /// A reader of the files of the request, with no file open.
    pub(super) fn new(state: &'a ApiState) -> Self {
        Self {
            state,
            held: tokio::sync::Mutex::new(None),
        }
    }

    /// The file of `shard`. `None` is a slot with no file. Drop the handle
    /// before the next call, so the reader can close the file.
    ///
    /// # Errors
    ///
    /// Returns the text of a failed open, or of a shard that no file of
    /// the request serves.
    pub(super) async fn get(&self, shard: i32) -> Result<Option<HarvestSqlite>, String> {
        let mut held = self.held.lock().await;
        if let Some((_, handle, _)) = held.as_ref().filter(|(open, ..)| *open == shard) {
            return Ok(Some(handle.clone()));
        }
        if let Some((_, handle, opened)) = held.take() {
            drop(handle);
            close(self.state, opened).await;
        }
        let file = open(self.state, shard, false).await;
        if let Some((Ok(Some(handle)), opened)) = &file {
            *held = Some((shard, handle.clone(), opened.clone()));
        }
        drop(held);
        match file {
            Some((Ok(file), _)) => Ok(file),
            Some((Err(error), _)) => Err(error.to_string()),
            None => Err(format!("shard {shard} holds no Harvest file here")),
        }
    }

    /// Close the file that the reader holds, and wait for the close.
    pub(super) async fn close(self) {
        let held = self.held.lock().await.take();
        if let Some((_, handle, opened)) = held {
            drop(handle);
            close(self.state, opened).await;
        }
    }
}

impl Drop for OneFile<'_> {
    /// A reader that ends with no call to [`OneFile::close`] still closes
    /// the file that it opened.
    fn drop(&mut self) {
        if let Some((_, handle, opened)) = self.held.get_mut().take() {
            drop(handle);
            release(self.state, opened);
        }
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
    let mut files = files(state, false);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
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
    let mut files = files(state, false);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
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
