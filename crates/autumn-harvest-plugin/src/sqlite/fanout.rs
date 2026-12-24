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
//! file. A write that leaves a hold or a setting, such as a pause or a
//! rate-limit baseline, creates a missing slot file. So a run that lands on
//! that slot later sees it. A write that moves stored rows, such as a
//! type-defaults job, opens no missing slot file, which holds no row. A
//! write that leaves a setting reaches a slot of another host through the
//! inbox, and the owner of the slot applies it. A write that asks a driver
//! for work, such as a retention run-now, reaches a slot of another host in
//! the same way. A slot that a write cannot open is a failed shard.

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Display;
use std::future::Future;

use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{ExecutionPage, ExecutionSummary, ListCursor, ListOrder};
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

/// What the open of one fan-out file gives.
enum Open {
    /// The file, and its slot key when this open opened it.
    File(
        Result<Option<HarvestSqlite>, HarvestSqliteError>,
        Option<FleetDbKey>,
    ),
    /// The background open of the slot file `key` found no room under
    /// `max_open`.
    NoRoom(FleetDbKey),
}

/// Open the file of `shard`. `create` opens a slot with a request open,
/// which creates a missing file. Otherwise a missing slot file is `None`.
async fn open(state: &ApiState, shard: i32, create: bool) -> Option<Open> {
    if let Some(handle) = super::api::request_file() {
        return (shard_of(state, &handle) == shard).then_some(Open::File(Ok(Some(handle)), None));
    }
    let Some(fleet) = slot_fleet(state) else {
        return (shard == FILE_SHARD).then(|| Open::File(control(state), None));
    };
    if shard == CONTROL_SHARD {
        return Some(Open::File(control(state), None));
    }
    let key = slot_key(fleet, shard)?;
    if create {
        // The owner of a slot of another host applies the write through
        // the inbox, as it applies a start that the slot route forwards.
        let opened = match fleet.open(&key).await {
            Err(refusal) => fleet.forward_to_owner(refusal),
            opened => opened,
        };
        return Some(Open::File(opened.map(Some), None));
    }
    Some(match fleet.open_existing_served(&key).await {
        Ok(Some((handle, opened))) => Open::File(Ok(Some(handle)), opened.then_some(key)),
        Ok(None) => Open::NoRoom(key),
        Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => Open::File(Ok(None), None),
        Err(error) => Open::File(Err(error), None),
    })
}

/// The tries of one background open that finds no room. Another open can
/// take the room that a close freed. A bound keeps a busy fleet from
/// holding the request.
const ROOM_TRIES: usize = 4;

/// Close one slot file so that a background open has room, and wait for
/// the close. Returns whether a close began.
///
/// It tries the files in `own` first, oldest first. These are the files
/// that the caller opened. `forget` drops the handle of a file of `own`
/// before its close. Then it tries each file that only a background open
/// used. A file that a request used stays open.
async fn make_room(
    state: &ApiState,
    own: &mut VecDeque<(i32, FleetDbKey)>,
    mut forget: impl FnMut(i32),
) -> bool {
    let Some(fleet) = slot_fleet(state) else {
        return false;
    };
    while let Some((shard, key)) = own.pop_front() {
        forget(shard);
        if fleet.close_background(&key).await {
            return true;
        }
    }
    fleet.close_any_background().await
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
/// Each step opens the next file only, so drop each [`ShardFile`] before
/// the next step. The files that the fan-out opened stay open after it,
/// as the file of a request does, until the idle close. A read that comes
/// soon after then opens no file again.
///
/// A background open never goes past `max_open`. When it finds no room,
/// the fan-out closes the oldest file that it opened, and tries again. So
/// a deployment with more slot files than `max_open` reads in full, and a
/// fan-out closes no file while the fleet has room.
pub(super) struct FanOut<'a> {
    state: &'a ApiState,
    shards: std::vec::IntoIter<i32>,
    create: bool,
    /// Whether a slot of another host gets a front handle, so that its
    /// owner applies the write. A read keeps the refusal of that slot.
    reach_owners: bool,
    /// The slot files that this fan-out opened, oldest first.
    own: VecDeque<(i32, FleetDbKey)>,
}

impl FanOut<'_> {
    /// The next file, or `None` after the last one.
    pub(super) async fn next(&mut self) -> Option<ShardFile> {
        for shard_id in self.shards.by_ref() {
            let mut tries = 0;
            loop {
                match open(self.state, shard_id, self.create).await {
                    None => break,
                    Some(Open::File(file, opened)) => {
                        if let Some(key) = opened {
                            self.own.push_back((shard_id, key));
                        }
                        let file = self.or_owner(file);
                        return Some(ShardFile { shard_id, file });
                    }
                    Some(Open::NoRoom(key)) => {
                        tries += 1;
                        if tries >= ROOM_TRIES
                            || !make_room(self.state, &mut self.own, |_| {}).await
                        {
                            let file = Err(super::fleet::no_room(&key));
                            return Some(ShardFile { shard_id, file });
                        }
                    }
                }
            }
        }
        None
    }

    /// The front handle of a slot of another host, when this fan-out
    /// reaches the owner of each slot. Any other file stays as it is.
    fn or_owner(
        &self,
        file: Result<Option<HarvestSqlite>, HarvestSqliteError>,
    ) -> Result<Option<HarvestSqlite>, HarvestSqliteError> {
        match (file, slot_fleet(self.state)) {
            (
                Err(refusal @ HarvestSqliteError::Fleet(FleetError::NotOwner { .. })),
                Some(fleet),
            ) if self.reach_owners => fleet.forward_to_owner(refusal).map(Some),
            (file, _) => file,
        }
    }
}

/// Every file of a fan-out of the request, in ascending shard order. See
/// [`FanOut`].
pub(super) fn files(state: &ApiState, create: bool) -> FanOut<'_> {
    FanOut {
        state,
        shards: expected(state).into_iter(),
        create,
        reach_owners: false,
        own: VecDeque::new(),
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

/// The files of a fan-out write that `scope` selects: every file, or the
/// file of the shard `scope`. A scope that no file serves selects no file,
/// as a Postgres pool with no such shard does. A write never creates a
/// missing slot file, which holds no row.
pub(super) fn scoped_files(state: &ApiState, scope: Option<i32>) -> FanOut<'_> {
    let mut targets = files(state, false);
    targets.shards = scoped_shards(state, scope).into_iter();
    targets
}

/// The shards that [`scoped_files`] visits, in ascending order.
pub(super) fn scoped_shards(state: &ApiState, scope: Option<i32>) -> Vec<i32> {
    expected(state)
        .into_iter()
        .filter(|shard| scope.is_none_or(|wanted| wanted == *shard))
        .collect()
}

/// The outcome of one admin write on each file of a fan-out.
pub(super) struct Applied<T> {
    /// The answer of each file that took the write, by shard.
    pub(super) per_shard: Vec<(i32, T)>,
    /// The error of each file that failed, by shard, in shard order.
    pub(super) failed: Vec<(i32, HarvestSqliteError)>,
    /// How many files the write tried. A slot with no file counts as tried.
    pub(super) targets: usize,
}

impl<T> Applied<T> {
    /// One line for each file that failed, as one Postgres shard reports it.
    pub(super) fn failures(&self) -> Vec<String> {
        self.failed
            .iter()
            .map(|(shard_id, error)| format!("shard {shard_id}: {error}"))
            .collect()
    }

    /// The failures, joined. It is empty when no file failed.
    pub(super) fn summary(&self) -> String {
        self.failures().join("; ")
    }

    /// The failures, joined, when some file failed.
    pub(super) fn partial(&self) -> Option<String> {
        (!self.failed.is_empty()).then(|| self.summary())
    }
}

/// Run `write` on each file of `targets`, in ascending shard order.
///
/// A failed open or a failed write does not stop the others, as a failed
/// Postgres shard does not. A slot with no file takes no write. The caller
/// reads the failed files and decides the answer, so a write that missed a
/// file never reads as done.
pub(super) async fn apply_each<T, F, Fut>(mut targets: FanOut<'_>, mut write: F) -> Applied<T>
where
    F: FnMut(i32, HarvestSqlite) -> Fut,
    Fut: Future<Output = Result<T, HarvestSqliteError>>,
{
    let mut applied = Applied {
        per_shard: Vec::new(),
        failed: Vec::new(),
        targets: 0,
    };
    while let Some(ShardFile { shard_id, file }) = targets.next().await {
        applied.targets += 1;
        let outcome = match file {
            Ok(Some(handle)) => write(shard_id, handle).await,
            Ok(None) => continue,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(outcome) => applied.per_shard.push((shard_id, outcome)),
            Err(error) => applied.failed.push((shard_id, error)),
        }
    }
    applied
}

/// Run `write` on every file of an admin write with no shard scope.
///
/// It is the control file outside slot mode, or the file of a tenant
/// route. In slot mode it is each slot file and the control file. `create`
/// opens a missing slot file, so a run that lands there later sees the
/// change. Without it, a slot with no file takes no write.
pub(super) async fn write_every_file<T, F, Fut>(
    state: &ApiState,
    create: bool,
    write: F,
) -> Applied<T>
where
    F: FnMut(i32, HarvestSqlite) -> Fut,
    Fut: Future<Output = Result<T, HarvestSqliteError>>,
{
    apply_each(files(state, create), write).await
}

/// Run `write` on every file of an admin write with no shard scope, and on
/// each slot of another host.
///
/// A slot with no file here takes no write, as in [`write_every_file`]
/// without `create`. A slot of another host takes the write through the
/// inbox. Its owner applies the write to the file, or gives the answer of
/// the write for a missing file.
pub(super) async fn write_every_host_file<T, F, Fut>(state: &ApiState, write: F) -> Applied<T>
where
    F: FnMut(i32, HarvestSqlite) -> Fut,
    Fut: Future<Output = Result<T, HarvestSqliteError>>,
{
    let mut targets = files(state, false);
    targets.reach_owners = true;
    apply_each(targets, write).await
}

/// Whether `state` serves slot mode.
pub(super) fn slot_mode(state: &ApiState) -> bool {
    slot_fleet(state).is_some()
}

/// The open files of a reader that visits the shards in any order.
#[derive(Default)]
struct Held {
    /// The handle of each open file, by its shard.
    files: BTreeMap<i32, HarvestSqlite>,
    /// The slot files that the reader opened, oldest first.
    own: VecDeque<(i32, FleetDbKey)>,
}

/// The open files of a reader that visits the shards in any order, such
/// as a history export.
///
/// It holds each file that it opened until its end. So a load reads the
/// file that its candidate read opened, and never opens it again. Only an
/// open that finds no room under `max_open` closes the oldest file that
/// the reader opened. The files stay open after the reader, as for
/// [`FanOut`].
pub(super) struct HeldFiles<'a> {
    state: &'a ApiState,
    held: tokio::sync::Mutex<Held>,
}

impl<'a> HeldFiles<'a> {
    /// A reader of the files of the request, with no file open.
    pub(super) fn new(state: &'a ApiState) -> Self {
        Self {
            state,
            held: tokio::sync::Mutex::new(Held::default()),
        }
    }

    /// The file of `shard`. `None` is a slot with no file.
    ///
    /// # Errors
    ///
    /// Returns the text of a failed open, or of a shard that no file of
    /// the request serves.
    pub(super) async fn get(&self, shard: i32) -> Result<Option<HarvestSqlite>, String> {
        // The lock spans the open, so two loads of one shard open it once.
        let mut held = self.held.lock().await;
        let file = held_open(self.state, &mut held, shard).await;
        drop(held);
        file
    }
}

/// The file of `shard` for [`HeldFiles::get`], from `held` or from a new
/// open that `held` then keeps.
async fn held_open(
    state: &ApiState,
    held: &mut Held,
    shard: i32,
) -> Result<Option<HarvestSqlite>, String> {
    if let Some(handle) = held.files.get(&shard) {
        return Ok(Some(handle.clone()));
    }
    let mut tries = 0;
    loop {
        match open(state, shard, false).await {
            None => return Err(format!("shard {shard} holds no Harvest file here")),
            Some(Open::File(Ok(Some(handle)), opened)) => {
                held.files.insert(shard, handle.clone());
                if let Some(key) = opened {
                    held.own.push_back((shard, key));
                }
                return Ok(Some(handle));
            }
            Some(Open::File(Ok(None), _)) => return Ok(None),
            Some(Open::File(Err(error), _)) => return Err(error.to_string()),
            Some(Open::NoRoom(key)) => {
                tries += 1;
                let Held { files, own } = held;
                if tries >= ROOM_TRIES
                    || !make_room(state, own, |shard| {
                        files.remove(&shard);
                    })
                    .await
                {
                    return Err(super::fleet::no_room(&key).to_string());
                }
            }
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

/// The first `size` rows of the pages of each file in `order`, and the
/// cursor of the next page.
///
/// The merge takes the first head row of the pages in `order` each time.
/// So it keeps the order of each file, and the position of a file is its
/// last row taken.
/// A file that gave no row keeps its old position. The next page exists
/// when a page has a row left, or when a file has rows past its page.
pub(super) fn merge_pages(
    pages: Vec<(i32, ExecutionPage)>,
    mut positions: BTreeMap<i32, ListCursor>,
    size: usize,
    order: ListOrder,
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
        let heads = heads.iter_mut().filter(|(_, rows, _)| !rows.is_empty());
        let first = match order {
            ListOrder::NewestFirst => {
                heads.max_by(|(_, a, _), (_, b, _)| key(&a[0]).cmp(&key(&b[0])))
            }
            ListOrder::OldestFirst => {
                heads.min_by(|(_, a, _), (_, b, _)| key(&a[0]).cmp(&key(&b[0])))
            }
        };
        let Some((shard, page, _)) = first else {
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
