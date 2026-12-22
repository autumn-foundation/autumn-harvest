//! The relay of the external requests between the files of slot mode.
//!
//! A run that signals, cancels or awaits a run in another file records only
//! its request. The outbox of its file keeps the request pending, as the
//! Postgres caller defers a request to a run on another shard. After each
//! pass, a driver hands the pending requests of its file to this relay.
//!
//! The relay mirrors the Postgres outbox sweeps:
//!
//! - It finds the target. An exec id names its file. A by-id key fans out
//!   over the control file and every slot file, and the Postgres
//!   `merge_locations` ranks the runs. A slot with no file holds no run. A
//!   slot that this process cannot read is uninspected.
//! - It delivers in the target file, through the driver of that file.
//! - It records the outcome in one transaction of the caller file, through
//!   the driver of the caller file.
//! - No run anywhere fails `target_unknown` only after the grace window.
//!   An uninspected slot keeps the request pending, so the answer is never
//!   a false `target_unknown`.
//! - A by-id cancel that ends a live run, or that a partial fan-out found,
//!   holds back `ExternalCancelDelivered`. A later complete fan-out records
//!   it.
//!
//! The delivery id of a request comes from the caller history. A signal
//! dedups on its own key, or else on that id, so a retry never stages the
//! signal twice in one target run.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use autumn_harvest::ExecutionId;
use autumn_harvest::WorkflowEvent;
use autumn_harvest::shard_rules::{
    ResolvedRun, TargetLocation, UninspectedReasonKind, UninspectedShard, merge_locations,
};
use autumn_harvest::types::{ExternalTarget, ShardId};
use autumn_harvest_sqlite::{
    AwaitAnswer, CancelAnswer, ExternalRequest, ExternalRequestKind, SignalAnswer, SqliteRuntime,
};
use autumn_web::db::fleet::FleetError;
use autumn_web::fleet_layout::FleetDbKey;
use tokio::sync::mpsc;

use super::HarvestSqliteError;
use super::driver::Command;
use super::fleet::HarvestFleet;
use super::handle::HarvestSqlite;
use super::slots::{ExecTarget, exec_target, key_of};

/// The most requests that one pass of a driver hands to the relay.
const RELAY_BATCH: usize = 64;

/// The wait before the relay tries a pending request again.
const RETRY: Duration = Duration::from_secs(1);

/// The most hops of an await along a chain that crosses files.
const MAX_AWAIT_HOPS: usize = 64;

/// The relay of one process. Each driver of slot mode shares it.
pub struct Relay {
    fleet: Arc<OnceLock<HarvestFleet>>,
    control: Arc<OnceLock<HarvestSqlite>>,
    /// `WorkerConfig::unknown_target_grace_window`, as on Postgres.
    grace: Duration,
    /// The requests in flight, and the next try of each pending one, by
    /// delivery id.
    turns: Mutex<HashMap<String, Turn>>,
}

/// The state of one request in the relay.
#[derive(Clone, Copy)]
enum Turn {
    /// A task delivers it now.
    InFlight,
    /// It stays pending until this time.
    NotBefore(Instant),
}

/// What a delivery decides for its request.
enum Decision {
    /// Record this outcome in the caller file.
    Record(WorkflowEvent),
    /// No file holds the target. Fail it `target_unknown` after the grace.
    Unknown,
    /// Keep the request pending, and try it again later.
    Pending,
}

/// Where the run of an exec id lives.
enum Located {
    /// The file that holds the run, and the key to close after the step
    /// when the relay opened the file.
    File(HarvestSqlite, Option<FleetDbKey>),
    /// No file of the deployment can hold the run.
    Absent,
    /// The file cannot be read here.
    Uninspected,
}

impl Relay {
    /// A relay over the cells of the control file and the slot fleet. The
    /// boot fills the cells after the drivers start. A request before that
    /// stays pending.
    pub(crate) fn new(
        fleet: Arc<OnceLock<HarvestFleet>>,
        control: Arc<OnceLock<HarvestSqlite>>,
        grace: Duration,
    ) -> Self {
        Self {
            fleet,
            control,
            grace,
            turns: Mutex::new(HashMap::new()),
        }
    }

    /// The relay of slot mode, over the cells of `handles`. It waits the
    /// grace window of `config`. Another layout gets no relay.
    pub(super) fn of_slots(
        files: &super::Files,
        handles: &super::Handles,
        config: &autumn_harvest::builder::WorkerConfig,
    ) -> Option<Arc<Self>> {
        matches!(files, super::Files::Slots(..)).then(|| {
            Arc::new(Self::new(
                Arc::clone(&handles.fleet),
                Arc::clone(&handles.control),
                config.unknown_target_grace_window,
            ))
        })
    }

    /// Hand the pending requests of the file of `runtime` to the relay.
    ///
    /// `own` reaches the driver of that file. It is weak, so the relay never
    /// keeps a stopped driver alive. Each request goes to its own task, so a
    /// slow target never holds back the driver.
    pub(crate) fn pass(self: &Arc<Self>, runtime: &SqliteRuntime, own: &mpsc::WeakSender<Command>) {
        let requests = match runtime.external_requests(RELAY_BATCH) {
            Ok(requests) => requests,
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite cannot read its external outbox");
                return;
            }
        };
        let now = Instant::now();
        self.prune(now);
        for request in requests {
            let id = request.delivery_id();
            if !self.begin(&id, now) {
                continue;
            }
            let relay = Arc::clone(self);
            let own = own.clone();
            tokio::spawn(async move {
                let resolved = relay.relay(request, &own).await;
                relay.end(&id, resolved);
            });
        }
    }

    /// Mark `id` in flight, unless it is in flight or waits for its retry.
    fn begin(&self, id: &str, now: Instant) -> bool {
        let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
        match turns.get(id) {
            Some(Turn::InFlight) => false,
            Some(Turn::NotBefore(at)) if *at > now => false,
            _ => {
                turns.insert(id.to_owned(), Turn::InFlight);
                true
            }
        }
    }

    /// End the turn of `id`. A resolved request leaves the relay. A pending
    /// one waits for its retry.
    fn end(&self, id: &str, resolved: bool) {
        let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
        if resolved {
            turns.remove(id);
        } else {
            turns.insert(id.to_owned(), Turn::NotBefore(Instant::now() + RETRY));
        }
    }

    /// Drop the retry of each request that no pass asked for in a while,
    /// such as one whose caller ended.
    fn prune(&self, now: Instant) {
        let stale = RETRY * 60;
        self.turns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, turn| match turn {
                Turn::InFlight => true,
                Turn::NotBefore(at) => now.saturating_duration_since(*at) < stale,
            });
    }

    /// Deliver `request` and record its outcome. Returns `true` when the
    /// caller file recorded an outcome.
    async fn relay(&self, request: ExternalRequest, own: &mpsc::WeakSender<Command>) -> bool {
        let decision = match &request.kind {
            ExternalRequestKind::Signal { .. } => self.signal(&request).await,
            ExternalRequestKind::Cancel { cancel_id, target } => {
                self.cancel(*cancel_id, target).await
            }
            ExternalRequestKind::Await { await_id, target } => {
                self.await_target(*await_id, *target).await
            }
            _ => Decision::Pending,
        };
        if matches!(decision, Decision::Pending) {
            return false;
        }
        let grace = self.grace;
        let Some(sender) = own.upgrade() else {
            return false;
        };
        let (reply, answer) = tokio::sync::oneshot::channel();
        let job = Box::new(move |runtime: &mut SqliteRuntime| {
            let recorded = match decision {
                Decision::Record(event) => runtime.resolve_external_request(&request, &event),
                Decision::Unknown => runtime.fail_unknown_target(&request, grace),
                Decision::Pending => Ok(false),
            };
            let _ = reply.send(log_failure(recorded));
        });
        if sender.send(Command::Run(job)).await.is_err() {
            return false;
        }
        drop(sender);
        answer.await.unwrap_or(false)
    }

    /// Deliver a signal request.
    async fn signal(&self, request: &ExternalRequest) -> Decision {
        let ExternalRequestKind::Signal {
            signal_id,
            target,
            signal_name,
            payload,
            idempotency_key,
        } = &request.kind
        else {
            return Decision::Pending;
        };
        let signal_id = *signal_id;
        let Some(key) = request.signal_dedup_key() else {
            return Decision::Pending;
        };
        let deliver = |file: HarvestSqlite, exec: ExecutionId, by_id: bool| {
            let (name, payload, key) = (signal_name.clone(), payload.clone(), key.clone());
            async move {
                file.run(move |runtime| {
                    runtime.deliver_external_signal(exec, by_id, &name, &payload, &key)
                })
                .await
            }
        };
        let answer = match target {
            ExternalTarget::ExecutionId(exec) => match self.file_of(*exec).await {
                Located::File(file, opened) => {
                    let answer = deliver(file, *exec, false).await;
                    self.close(opened).await;
                    answer
                }
                Located::Absent => return Decision::Unknown,
                Located::Uninspected => return Decision::Pending,
            },
            ExternalTarget::WorkflowId {
                workflow_name,
                workflow_id,
            } => {
                let keyed = idempotency_key
                    .as_deref()
                    .is_some_and(|key| !key.is_empty());
                let fanout = self.fan_out(workflow_name, workflow_id, Some(&key)).await;
                if fanout.key_held {
                    return delivered_signal(signal_id);
                }
                let location = merge_locations(fanout.runs, fanout.uninspected, keyed);
                let TargetLocation::Found { shard, run, .. } = location else {
                    return match location {
                        TargetLocation::NotFound => Decision::Unknown,
                        _ => Decision::Pending,
                    };
                };
                let Located::File(file, opened) = self.file_of_shard(shard).await else {
                    return Decision::Pending;
                };
                let live = !autumn_harvest::erase::is_terminal_state(&run.state);
                let answer = deliver(file, run.exec_id, true).await;
                self.close(opened).await;
                match answer {
                    // The run moved after the fan-out. A later sweep finds it
                    // again, as the Postgres by-id verdict leaves it pending.
                    Ok(Ok(SignalAnswer::Failed(_) | SignalAnswer::NotFound)) if live => {
                        return Decision::Pending;
                    }
                    Ok(Ok(SignalAnswer::NotFound)) => return Decision::Unknown,
                    answer => answer,
                }
            }
        };
        match answer {
            Ok(Ok(SignalAnswer::Delivered)) => delivered_signal(signal_id),
            Ok(Ok(SignalAnswer::Failed(reason_code))) => {
                Decision::Record(WorkflowEvent::ExternalSignalFailed {
                    signal_id,
                    reason_code,
                })
            }
            Ok(Ok(SignalAnswer::NotFound)) => Decision::Unknown,
            _ => Decision::Pending,
        }
    }

    /// Deliver a cancel request.
    ///
    /// An exec id names one run, so its cancel reports at once. A by-id
    /// cancel asserts that no run of the key is live. So it reports only on
    /// a complete fan-out whose winner was terminal already, as on Postgres.
    async fn cancel(
        &self,
        cancel_id: autumn_harvest::types::ExternalCancelId,
        target: &ExternalTarget,
    ) -> Decision {
        let delivered = || Decision::Record(WorkflowEvent::ExternalCancelDelivered { cancel_id });
        let cancel = |file: HarvestSqlite, exec: ExecutionId| async move {
            file.run(move |runtime| runtime.cancel_external_target(exec))
                .await
        };
        match target {
            ExternalTarget::ExecutionId(exec) => match self.file_of(*exec).await {
                Located::File(file, opened) => {
                    let answer = cancel(file, *exec).await;
                    self.close(opened).await;
                    match answer {
                        Ok(Ok(CancelAnswer::Cancelled | CancelAnswer::AlreadyTerminal)) => {
                            delivered()
                        }
                        Ok(Ok(CancelAnswer::NotFound)) => Decision::Unknown,
                        _ => Decision::Pending,
                    }
                }
                Located::Absent => Decision::Unknown,
                Located::Uninspected => Decision::Pending,
            },
            ExternalTarget::WorkflowId {
                workflow_name,
                workflow_id,
            } => {
                let fanout = self.fan_out(workflow_name, workflow_id, None).await;
                let location = merge_locations(fanout.runs, fanout.uninspected, false);
                match location {
                    TargetLocation::Found {
                        shard,
                        run,
                        uninspected,
                        other_live,
                        ..
                    } => {
                        let live = !autumn_harvest::erase::is_terminal_state(&run.state);
                        if live {
                            if let Located::File(file, opened) = self.file_of_shard(shard).await {
                                let _ = cancel(file, run.exec_id).await;
                                self.close(opened).await;
                            }
                            // The cancel stands. A later complete fan-out
                            // makes the assertion.
                            return Decision::Pending;
                        }
                        if uninspected.is_empty() && other_live.is_empty() {
                            delivered()
                        } else {
                            Decision::Pending
                        }
                    }
                    TargetLocation::NotFound => Decision::Unknown,
                    _ => Decision::Pending,
                }
            }
        }
    }

    /// Read the outcome of an await. The chain of the target can cross
    /// files, so the relay follows each successor to its file.
    async fn await_target(
        &self,
        await_id: autumn_harvest::types::ExternalAwaitId,
        target: ExecutionId,
    ) -> Decision {
        let mut run = target;
        for _ in 0..MAX_AWAIT_HOPS {
            let (file, opened) = match self.file_of(run).await {
                Located::File(file, opened) => (file, opened),
                Located::Absent if run == target => return Decision::Unknown,
                Located::Absent | Located::Uninspected => return Decision::Pending,
            };
            let answer = file
                .run(move |runtime| runtime.external_await_answer(await_id, run))
                .await;
            drop(file);
            self.close(opened).await;
            match answer {
                Ok(Ok(AwaitAnswer::Outcome(event))) => return Decision::Record(event),
                Ok(Ok(AwaitAnswer::NotFound)) if run == target => return Decision::Unknown,
                Ok(Ok(AwaitAnswer::Moved(next))) => run = next,
                _ => return Decision::Pending,
            }
        }
        Decision::Pending
    }

    /// The file of the run `exec`.
    async fn file_of(&self, exec: ExecutionId) -> Located {
        let (Some(fleet), Some(control)) = (self.fleet.get(), self.control.get()) else {
            return Located::Uninspected;
        };
        let Some((_, slots)) = fleet.slot_placement() else {
            return Located::File(control.clone(), None);
        };
        match exec_target(slots, exec) {
            ExecTarget::Control => Located::File(control.clone(), None),
            ExecTarget::Slot(key) => open_slot(fleet, &key).await,
            ExecTarget::Unknown(_) => Located::Absent,
        }
    }

    /// The file of the shard `shard`: the control file, or a slot file.
    async fn file_of_shard(&self, shard: ShardId) -> Located {
        let (Some(fleet), Some(control)) = (self.fleet.get(), self.control.get()) else {
            return Located::Uninspected;
        };
        if shard == ShardId::UNENCODED {
            return Located::File(control.clone(), None);
        }
        let key = fleet
            .slot_placement()
            .and_then(|(_, slots)| key_of(slots, shard));
        match key {
            Some(key) => open_slot(fleet, &key).await,
            None => Located::Absent,
        }
    }

    /// Close the slot file `opened` that a step of the relay opened, and
    /// wait for the close. A file in use stays open.
    async fn close(&self, opened: Option<FleetDbKey>) {
        if let (Some(key), Some(fleet)) = (opened, self.fleet.get()) {
            fleet.close_background(&key).await;
        }
    }

    /// Read the run of a by-id key in the control file and each slot file.
    /// With `key`, also check each file for a signal of that key.
    ///
    /// It reads one file at a time, and closes each file that it opened
    /// before it opens the next. So more slot files than `max_open` still
    /// give a complete read, as the fan-out of a request does.
    async fn fan_out(&self, workflow_name: &str, workflow_id: &str, key: Option<&str>) -> Fanout {
        let mut fanout = Fanout::default();
        let (Some(fleet), Some(control)) = (self.fleet.get(), self.control.get()) else {
            fanout.uninspected.push(UninspectedShard::new(
                ShardId::UNENCODED,
                "the slot fleet is not running yet",
                UninspectedReasonKind::NoPool,
            ));
            return fanout;
        };
        let wanted = (workflow_name, workflow_id, key);
        fanout.read(ShardId::UNENCODED, control, wanted).await;
        let Some((_, slots)) = fleet.slot_placement() else {
            return fanout;
        };
        for slot in slots {
            let Some(file_key) = key_of(slots, *slot) else {
                continue;
            };
            match open_tracked(fleet, &file_key).await {
                Ok(Some((file, opened))) => {
                    fanout.read(*slot, &file, wanted).await;
                    drop(file);
                    if opened {
                        fleet.close_background(&file_key).await;
                    }
                }
                Ok(None) => fanout.uninspected.push(UninspectedShard::new(
                    *slot,
                    format!("the fleet has no room to open {file_key} now (max_open)"),
                    UninspectedReasonKind::AcquireTimeout,
                )),
                Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => {}
                Err(error) => fanout.uninspected.push(UninspectedShard::new(
                    *slot,
                    error.to_string(),
                    UninspectedReasonKind::AcquireTimeout,
                )),
            }
        }
        fanout
    }
}

/// The tries of one background open that finds no room.
const ROOM_TRIES: usize = 4;

/// Open the slot file `key` with a background open, only when it exists,
/// and whether this open opened it. `None` is no room under `max_open`.
///
/// An open that finds no room closes one file that only background work
/// used, and tries again. A bound keeps a busy fleet from holding the
/// relay.
async fn open_tracked(
    fleet: &HarvestFleet,
    key: &FleetDbKey,
) -> Result<Option<(HarvestSqlite, bool)>, HarvestSqliteError> {
    for _ in 0..ROOM_TRIES {
        if let Some(found) = fleet.open_existing_tracked(key).await? {
            return Ok(Some(found));
        }
        if !fleet.close_any_background().await {
            break;
        }
    }
    Ok(None)
}

/// Open the slot file `key` with a background open, only when it exists.
async fn open_slot(fleet: &HarvestFleet, key: &FleetDbKey) -> Located {
    match open_tracked(fleet, key).await {
        Ok(Some((file, opened))) => Located::File(file, opened.then(|| key.clone())),
        Ok(None) => Located::Uninspected,
        Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => Located::Absent,
        Err(error) => {
            tracing::debug!(%error, %key, "the relay cannot read a slot file");
            Located::Uninspected
        }
    }
}

/// What a by-id fan-out found.
#[derive(Default)]
struct Fanout {
    /// The run of the key in each file that holds one.
    runs: Vec<(ShardId, ResolvedRun)>,
    /// The files that could not be read.
    uninspected: Vec<UninspectedShard>,
    /// A file holds a signal of the dedup key in the chain of the key.
    key_held: bool,
}

impl Fanout {
    /// Read the file of `shard` for the key `(name, id, dedup key)`.
    async fn read(
        &mut self,
        shard: ShardId,
        file: &HarvestSqlite,
        (workflow_name, workflow_id, key): (&str, &str, Option<&str>),
    ) {
        match fanout_read(file, workflow_name, workflow_id, key).await {
            Ok((run, held)) => {
                self.key_held |= held;
                if let Some(run) = run {
                    self.runs.push((shard, run));
                }
            }
            Err(error) => self.uninspected.push(UninspectedShard::new(
                shard,
                error.to_string(),
                UninspectedReasonKind::QueryError,
            )),
        }
    }
}

/// The run of a by-id key in `file`, and whether its chain there holds a
/// signal of `key`.
async fn fanout_read(
    file: &HarvestSqlite,
    workflow_name: &str,
    workflow_id: &str,
    key: Option<&str>,
) -> Result<(Option<ResolvedRun>, bool), HarvestSqliteError> {
    let run = file.resolved_run(workflow_name, workflow_id).await?;
    let Some(key) = key else {
        return Ok((run, false));
    };
    let (name, id, key) = (
        workflow_name.to_owned(),
        workflow_id.to_owned(),
        key.to_owned(),
    );
    let held = file
        .run(move |runtime| runtime.signal_key_holder(&name, &id, &key))
        .await??;
    Ok((run, held.is_some()))
}

const fn delivered_signal(signal_id: autumn_harvest::types::ExternalSignalId) -> Decision {
    Decision::Record(WorkflowEvent::ExternalSignalDelivered { signal_id })
}

/// The result of a record, with a failure logged.
fn log_failure(result: Result<bool, autumn_harvest_sqlite::SqliteError>) -> bool {
    result.unwrap_or_else(|error| {
        tracing::warn!(%error, "harvest-sqlite cannot record an external outcome");
        false
    })
}
