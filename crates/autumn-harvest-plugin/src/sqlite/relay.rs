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
//!   file that a sibling process drives is read through a reader of this
//!   process. Only a slot that this process cannot read is uninspected.
//! - It delivers in the target file, through the driver of that file. A
//!   file that another process or host drives gets the op through the
//!   inbox of the control database. The owner applies it, and the relay
//!   reads the outcome on a later try. Inside the grace window, a miss of
//!   the owner is not final. The relay puts the row back, so a run that
//!   appears late still gets the op.
//! - It needs no driver of the control file. A standby process drives slot
//!   files, so it relays too. It reads the control file through a front
//!   handle, and sends each op for that file through the inbox.
//! - It records the outcome in one transaction of the caller file, through
//!   the driver of the caller file.
//! - No run anywhere fails `target_unknown` only after the grace window.
//!   An uninspected slot keeps the request pending, so the answer is never
//!   a false `target_unknown`.
//! - A by-id cancel that ends a live run, or that a partial fan-out found,
//!   holds back `ExternalCancelDelivered`. A later complete fan-out records
//!   it.
//! - Each pass reads the next page of the outbox, and wraps to the oldest
//!   row at the end. Each Postgres sweep skips the rows that it has seen.
//!   So awaits of runs that never end cannot hide a newer request.
//!
//! - A try that waits for an inbox outcome retries at the next commit on
//!   the control database, through the wake of the inbox. The retry wait
//!   stays the floor.
//!
//! The delivery id of a request comes from the caller history. A signal
//! dedups on its own key, or else on that id, so a retry never stages the
//! signal twice in one target run.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use autumn_harvest::ExecutionId;
use autumn_harvest::WorkflowEvent;
use autumn_harvest::shard_rules::{
    ResolvedRun, TargetLocation, UninspectedReasonKind, UninspectedShard, merge_locations,
};
use autumn_harvest::types::{ExternalTarget, ShardId};
use autumn_harvest_sqlite::{
    AwaitAnswer, CancelAnswer, ExternalRequest, ExternalRequestKind, InboxOp, InboxOutcome,
    SignalAnswer, SqliteRuntime,
};
use autumn_web::db::fleet::FleetError;
use autumn_web::fleet_layout::FleetDbKey;
use tokio::sync::mpsc;

use super::HarvestSqliteError;
use super::driver::Command;
use super::fleet::HarvestFleet;
use super::front::CONTROL_KEY;
use super::handle::HarvestSqlite;
use super::inbox::{Inbox, Settled};
use super::market::Market;
use super::slots::{ExecTarget, exec_target, key_of};

#[path = "relay_children.rs"]
mod children;

/// The most requests that one pass of a driver hands to the relay. Each
/// pass reads the page after the page of the pass before, so a full batch
/// of pending requests never hides a later one.
const RELAY_BATCH: usize = 64;

/// The wait before the relay tries a pending request again.
const RETRY: Duration = Duration::from_secs(1);

/// The most hops of an await along a chain that crosses files.
const MAX_AWAIT_HOPS: usize = 64;

/// The relay of one process. Each driver of slot mode shares it.
pub struct Relay {
    fleet: Arc<OnceLock<HarvestFleet>>,
    control: Arc<super::ControlCell>,
    /// A front handle of the control file, which a standby process fills.
    /// The relay uses it only while `control` is empty.
    control_front: OnceLock<HarvestSqlite>,
    /// `WorkerConfig::unknown_target_grace_window`, as on Postgres.
    grace: Duration,
    /// The requests in flight, and the next try of each pending one, by
    /// delivery id.
    turns: Mutex<HashMap<String, Turn>>,
    /// The inbox of the control database. The boot fills it. Until then, a
    /// request to a file that another process or host drives stays pending.
    inbox: OnceLock<Arc<Inbox>>,
    /// The requests whose last try posted to the inbox or read a pending
    /// row there, by delivery id.
    waiting: Mutex<HashSet<String>>,
    /// The task market of the control database. A process with no control
    /// database has none, and its drivers claim each queue.
    market: Option<Arc<Market>>,
    /// `true` in slot mode: the relay delivers the outbox and the children
    /// of each file to other files. A single file keeps its requests and
    /// its children in the file, so its relay holds the market only.
    routes: bool,
}

/// The state of one request in the relay.
#[derive(Clone)]
enum Turn {
    /// A task delivers it now. `woken` is `true` when the control database
    /// changed during the delivery.
    InFlight { woken: bool },
    /// It stays pending until this time.
    NotBefore(Instant),
    /// It waits for an inbox outcome until this time, or until the next
    /// commit on the control database. `own` reaches the driver of the
    /// caller file.
    Inboxed {
        at: Instant,
        own: mpsc::WeakSender<Command>,
    },
}

/// How a delivery of a request ended.
#[derive(Clone, Copy)]
enum Ending {
    /// The caller file recorded an outcome.
    Resolved,
    /// The request stays pending until its retry.
    Pending,
    /// The request waits for the outcome of an inbox row.
    Inboxed,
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
    /// The file that holds the run.
    File(HarvestSqlite),
    /// No file of the deployment can hold the run.
    Absent,
    /// The file cannot be read here.
    Uninspected,
    /// Another process or host drives the file. The op goes through the
    /// inbox.
    Elsewhere(Remote),
}

/// The inbox address of a file that another process or host drives.
struct Remote {
    /// The inbox key: a fleet key name, or the control key of the inbox.
    name: String,
    /// The routing slot of the file, or -1 for the control file.
    slot: i64,
}

impl Remote {
    /// The slot file `key`.
    fn slot_file(key: &FleetDbKey) -> Self {
        Self {
            name: key.name(),
            slot: i64::from(key.routing_slot()),
        }
    }

    /// The control file, at the inbox key `name`.
    fn control(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            slot: -1,
        }
    }
}

impl Located {
    /// The place of `file`. A front handle is a file that another process
    /// drives, at the inbox address `remote`.
    fn of(file: HarvestSqlite, remote: impl FnOnce() -> Remote) -> Self {
        if file.is_front() {
            Self::Elsewhere(remote())
        } else {
            Self::File(file)
        }
    }

    /// Whether an op can run at this place, here or through the inbox.
    const fn reachable(&self) -> bool {
        matches!(self, Self::File(_) | Self::Elsewhere(_))
    }
}

impl Relay {
    /// A relay over the cells of the control file and the slot fleet. The
    /// boot fills the cells after the drivers start. A request before that
    /// stays pending.
    pub(crate) fn new(
        fleet: Arc<OnceLock<HarvestFleet>>,
        control: Arc<super::ControlCell>,
        grace: Duration,
    ) -> Self {
        Self {
            fleet,
            control,
            control_front: OnceLock::new(),
            grace,
            turns: Mutex::new(HashMap::new()),
            inbox: OnceLock::new(),
            waiting: Mutex::new(HashSet::new()),
            market: None,
            routes: true,
        }
    }

    /// `true` when the relay delivers the outbox and the children of each
    /// file. The relay of a single file holds the task market only.
    pub(crate) const fn routes(&self) -> bool {
        self.routes
    }

    /// The task market of this process, if the fleet has one.
    pub(crate) const fn market(&self) -> Option<&Arc<Market>> {
        self.market.as_ref()
    }

    /// Give the relay the inbox of the control database.
    ///
    /// A task then waits for each commit on the control database. Each
    /// commit ends the retry wait of each request that waits for an inbox
    /// outcome, and wakes the driver of its caller file. The task ends when
    /// the relay or the watcher is gone.
    pub(crate) fn set_inbox(self: &Arc<Self>, inbox: Arc<Inbox>) {
        if let Some(market) = &self.market {
            market.set_inbox(Arc::clone(&inbox));
        }
        let mut wake = inbox.wake();
        if self.inbox.set(inbox).is_err() {
            return;
        }
        let relay = Arc::downgrade(self);
        tokio::spawn(async move {
            while wake.next().await {
                let Some(relay) = relay.upgrade() else {
                    return;
                };
                relay.woken();
            }
        });
    }

    /// Give the relay a front handle of the control file. A standby process
    /// calls it, because a sibling process drives the control file.
    pub(crate) fn set_control_front(&self, front: HarvestSqlite) {
        let _ = self.control_front.set(front);
    }

    /// The handle of the control file: its driver here, or else a front
    /// handle. `None` before the boot fills either.
    pub(super) fn control_handle(&self) -> Option<HarvestSqlite> {
        self.control
            .get()
            .or_else(|| self.control_front.get().cloned())
    }

    /// The place of the control file.
    fn control_place(&self) -> Located {
        let key = self
            .inbox
            .get()
            .map_or(CONTROL_KEY, |inbox| inbox.control_key());
        self.control_handle()
            .map_or(Located::Uninspected, |control| {
                Located::of(control, || Remote::control(key))
            })
    }

    /// End the retry wait of each request that waits for an inbox outcome,
    /// and wake the driver of its caller file. A request in flight retries
    /// at once when its delivery ends.
    fn woken(&self) {
        let mut owners = Vec::new();
        {
            let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
            turns.retain(|_, turn| match turn {
                Turn::InFlight { woken } => {
                    *woken = true;
                    true
                }
                Turn::Inboxed { own, .. } => {
                    owners.push(own.clone());
                    false
                }
                Turn::NotBefore(_) => true,
            });
        }
        for own in owners {
            poke(&own);
        }
    }

    /// The relay of the files of this process, over the cells of
    /// `handles`. It waits the grace window of `config`.
    ///
    /// Slot mode gets a relay that routes requests and children between
    /// files. A driving process with the control database `pool` also gets
    /// the task market, with the queues of `config`. A single file and a
    /// per-tenant layout get a relay only for the market, so with no `pool`
    /// they get none. A tenant file resolves each external request in its
    /// own file, so the relay routes nothing there. A front drives no file,
    /// so it gets no market.
    pub(super) fn of_files(
        files: &super::Files,
        handles: &super::Handles,
        config: &autumn_harvest::builder::WorkerConfig,
        pool: Option<
            &diesel_async::pooled_connection::deadpool::Pool<autumn_web::db::RuntimeConnection>,
        >,
    ) -> Option<Arc<Self>> {
        let routes = match files {
            super::Files::Slots(..) => true,
            super::Files::Single | super::Files::Tenant(_) if pool.is_some() => false,
            _ => return None,
        };
        let mut relay = Self::new(
            Arc::clone(&handles.fleet),
            Arc::clone(&handles.control),
            config.unknown_target_grace_window,
        );
        relay.routes = routes;
        relay.market = pool.map(|pool| Arc::new(Market::new(pool.clone(), config)));
        Some(Arc::new(relay))
    }

    /// Hand the pending requests of the file of `runtime` to the relay.
    ///
    /// `own` reaches the driver of that file. It is weak, so the relay never
    /// keeps a stopped driver alive. Each request goes to its own task, so a
    /// slow target never holds back the driver.
    pub(crate) fn pass(self: &Arc<Self>, runtime: &SqliteRuntime, own: &mpsc::WeakSender<Command>) {
        let requests = match runtime.next_external_requests(RELAY_BATCH) {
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
                let ending = relay.relay(request, &own).await;
                relay.end(&id, ending, &own);
            });
        }
    }

    /// Mark `id` in flight, unless it is in flight or waits for its retry.
    fn begin(&self, id: &str, now: Instant) -> bool {
        let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
        match turns.get(id) {
            Some(Turn::InFlight { .. }) => false,
            Some(Turn::NotBefore(at) | Turn::Inboxed { at, .. }) if *at > now => false,
            _ => {
                turns.insert(id.to_owned(), Turn::InFlight { woken: false });
                true
            }
        }
    }

    /// End the turn of `id`. A resolved request leaves the relay. A pending
    /// one waits for its retry. A request that waits for an inbox outcome
    /// also ends its wait at the next commit on the control database. When
    /// that commit came during the delivery, it retries at once.
    fn end(&self, id: &str, ending: Ending, own: &mpsc::WeakSender<Command>) {
        let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
        let woken = matches!(turns.get(id), Some(Turn::InFlight { woken: true }));
        let at = Instant::now() + RETRY;
        match ending {
            Ending::Resolved => {
                turns.remove(id);
            }
            Ending::Pending => {
                turns.insert(id.to_owned(), Turn::NotBefore(at));
            }
            Ending::Inboxed if woken => {
                turns.remove(id);
                drop(turns);
                poke(own);
            }
            Ending::Inboxed => {
                let own = own.clone();
                turns.insert(id.to_owned(), Turn::Inboxed { at, own });
            }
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
                Turn::InFlight { .. } => true,
                Turn::NotBefore(at) | Turn::Inboxed { at, .. } => {
                    now.saturating_duration_since(*at) < stale
                }
            });
    }

    /// Deliver `request` and record its outcome. Returns how the delivery
    /// ended.
    async fn relay(&self, request: ExternalRequest, own: &mpsc::WeakSender<Command>) -> Ending {
        let id = request.delivery_id();
        let decision = match &request.kind {
            ExternalRequestKind::Signal { .. } => self.signal(&request).await,
            ExternalRequestKind::Cancel { cancel_id, target } => {
                self.cancel(&request, *cancel_id, target).await
            }
            ExternalRequestKind::Await { await_id, target } => {
                self.await_target(&request, *await_id, *target).await
            }
            _ => Decision::Pending,
        };
        let inboxed = self
            .waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
        if matches!(decision, Decision::Pending) {
            return if inboxed {
                Ending::Inboxed
            } else {
                Ending::Pending
            };
        }
        let grace = self.grace;
        let Some(sender) = own.upgrade() else {
            return Ending::Pending;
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
            return Ending::Pending;
        }
        drop(sender);
        if answer.await.unwrap_or(false) {
            Ending::Resolved
        } else {
            Ending::Pending
        }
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
        let deliver = |place: Located, exec: ExecutionId, by_id: bool| {
            let op = InboxOp::Signal {
                target: exec,
                by_id,
                signal_name: signal_name.clone(),
                payload: payload.clone(),
                key: key.clone(),
            };
            async move {
                match self.apply(place, request, exec, op).await {
                    Some(InboxOutcome::Signal(answer)) => Some(answer),
                    _ => None,
                }
            }
        };
        let answer = match target {
            ExternalTarget::ExecutionId(exec) => match self.file_of(*exec).await {
                Located::Absent => return Decision::Unknown,
                Located::Uninspected => return Decision::Pending,
                place => deliver(place, *exec, false).await,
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
                let place = self.file_of_shard(shard).await;
                if !place.reachable() {
                    return Decision::Pending;
                }
                let live = !autumn_harvest::erase::is_terminal_state(&run.state);
                match deliver(place, run.exec_id, true).await {
                    // The run moved after the fan-out. A later sweep finds it
                    // again, as the Postgres by-id verdict leaves it pending.
                    Some(SignalAnswer::Failed(_) | SignalAnswer::NotFound) if live => {
                        return Decision::Pending;
                    }
                    Some(SignalAnswer::NotFound) => return Decision::Unknown,
                    answer => answer,
                }
            }
        };
        match answer {
            Some(SignalAnswer::Delivered) => delivered_signal(signal_id),
            Some(SignalAnswer::Failed(reason_code)) => {
                Decision::Record(WorkflowEvent::ExternalSignalFailed {
                    signal_id,
                    reason_code,
                })
            }
            Some(SignalAnswer::NotFound) => Decision::Unknown,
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
        request: &ExternalRequest,
        cancel_id: autumn_harvest::types::ExternalCancelId,
        target: &ExternalTarget,
    ) -> Decision {
        let delivered = || Decision::Record(WorkflowEvent::ExternalCancelDelivered { cancel_id });
        let cancel = |place: Located, exec: ExecutionId| async move {
            let op = InboxOp::Cancel { target: exec };
            match self.apply(place, request, exec, op).await {
                Some(InboxOutcome::Cancel(answer)) => Some(answer),
                _ => None,
            }
        };
        match target {
            ExternalTarget::ExecutionId(exec) => match self.file_of(*exec).await {
                Located::Absent => Decision::Unknown,
                Located::Uninspected => Decision::Pending,
                place => match cancel(place, *exec).await {
                    Some(CancelAnswer::Cancelled | CancelAnswer::AlreadyTerminal) => delivered(),
                    Some(CancelAnswer::NotFound) => Decision::Unknown,
                    _ => Decision::Pending,
                },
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
                            let place = self.file_of_shard(shard).await;
                            if place.reachable() {
                                let _ = cancel(place, run.exec_id).await;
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
        request: &ExternalRequest,
        await_id: autumn_harvest::types::ExternalAwaitId,
        target: ExecutionId,
    ) -> Decision {
        let mut run = target;
        for _ in 0..MAX_AWAIT_HOPS {
            let place = match self.file_of(run).await {
                Located::Absent if run == target => return Decision::Unknown,
                Located::Absent | Located::Uninspected => return Decision::Pending,
                place => place,
            };
            let op = InboxOp::Await {
                await_id,
                target: run,
            };
            match self.apply(place, request, run, op).await {
                Some(InboxOutcome::Await(AwaitAnswer::Outcome(event))) => {
                    return Decision::Record(event);
                }
                Some(InboxOutcome::Await(AwaitAnswer::NotFound)) if run == target => {
                    return Decision::Unknown;
                }
                Some(InboxOutcome::Await(AwaitAnswer::Moved(next))) => run = next,
                _ => return Decision::Pending,
            }
        }
        Decision::Pending
    }

    /// Run `op` of `request` on the run `exec`, in the file at `place`.
    /// `None` keeps the request pending.
    ///
    /// A file of this process runs the op through its driver. A file that
    /// another process or host drives gets the op through the inbox. The
    /// first try posts it. A later try reads the outcome of the owner.
    async fn apply(
        &self,
        place: Located,
        request: &ExternalRequest,
        exec: ExecutionId,
        op: InboxOp,
    ) -> Option<InboxOutcome> {
        match place {
            Located::File(file) => file
                .run(move |runtime| runtime.run_inbox_op(&op))
                .await
                .ok()?
                .ok(),
            Located::Elsewhere(remote) => {
                let id = inbox_id(request, exec);
                self.through_inbox(&id, &remote, &op, self.in_grace(request))
                    .await
            }
            Located::Absent | Located::Uninspected => None,
        }
    }

    /// Whether the grace window of `request` is still open. The caller
    /// file fails a request `target_unknown` only after it.
    fn in_grace(&self, request: &ExternalRequest) -> bool {
        let now_us = jiff::Timestamp::now().as_microsecond();
        !autumn_harvest_sqlite::grace_expired(request.requested_at_us, now_us, self.grace)
    }

    /// The outcome of the inbox row `id`, once its owner applied it. Until
    /// then, post the row. A second post changes nothing.
    ///
    /// A pending row marks its request as waiting, so the next commit on
    /// the control database ends the retry wait of the request. With
    /// `in_grace`, a miss puts the row back to PENDING, and the request
    /// waits for the plain retry. So the owner reads its file again for a
    /// run that appears late, at most once a retry.
    async fn through_inbox(
        &self,
        id: &str,
        remote: &Remote,
        op: &InboxOp,
        in_grace: bool,
    ) -> Option<InboxOutcome> {
        let inbox = self.inbox.get()?;
        match inbox.settled(id, in_grace).await {
            Ok(Settled::Final(outcome)) => return Some(outcome),
            Ok(Settled::Rearmed) => return None,
            Ok(Settled::Open) => {}
            Err(error) => {
                tracing::warn!(%error, "the relay cannot read the inbox");
                return None;
            }
        }
        if let Err(error) = inbox.post_to(id, &remote.name, remote.slot, op).await {
            tracing::warn!(%error, "the relay cannot post to the inbox");
            return None;
        }
        if let Some((request, _)) = id.rsplit_once('@') {
            self.waiting
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(request.to_owned());
        }
        None
    }

    /// The file of the run `exec`. The slot placement alone names a slot
    /// file, so a slot target needs no handle of the control file.
    async fn file_of(&self, exec: ExecutionId) -> Located {
        let Some(fleet) = self.fleet.get() else {
            return Located::Uninspected;
        };
        let Some((_, slots)) = fleet.slot_placement() else {
            return self.control_place();
        };
        match exec_target(slots, exec) {
            ExecTarget::Control => self.control_place(),
            ExecTarget::Slot(key) => open_slot(fleet, &key).await,
            ExecTarget::Unknown(_) => Located::Absent,
        }
    }

    /// The file of the shard `shard`: the control file, or a slot file.
    async fn file_of_shard(&self, shard: ShardId) -> Located {
        let Some(fleet) = self.fleet.get() else {
            return Located::Uninspected;
        };
        if shard == ShardId::UNENCODED {
            return self.control_place();
        }
        let key = fleet
            .slot_placement()
            .and_then(|(_, slots)| key_of(slots, shard));
        match key {
            Some(key) => open_slot(fleet, &key).await,
            None => Located::Absent,
        }
    }

    /// Read the run of a by-id key in the control file and each slot file.
    /// With `key`, also check each file for a signal of that key.
    ///
    /// It reads one file at a time, and holds no handle between files. The
    /// files that it opened stay open until the idle close, as for the
    /// fan-out of a request. An open with no room closes another file
    /// first. So more slot files than `max_open` still give a complete
    /// read. A file that a sibling process drives, the control file
    /// included, is read through a front handle.
    async fn fan_out(&self, workflow_name: &str, workflow_id: &str, key: Option<&str>) -> Fanout {
        let mut fanout = Fanout::default();
        let Some(fleet) = self.fleet.get() else {
            fanout.uninspected.push(UninspectedShard::new(
                ShardId::UNENCODED,
                "the slot fleet is not running yet",
                UninspectedReasonKind::NoPool,
            ));
            return fanout;
        };
        let wanted = (workflow_name, workflow_id, key);
        match self.control_handle() {
            Some(control) => fanout.read(ShardId::UNENCODED, &control, wanted).await,
            None => fanout.uninspected.push(UninspectedShard::new(
                ShardId::UNENCODED,
                "the control file has no handle in this process yet",
                UninspectedReasonKind::NoPool,
            )),
        }
        let Some((_, slots)) = fleet.slot_placement() else {
            return fanout;
        };
        for slot in slots {
            let Some(file_key) = key_of(slots, *slot) else {
                continue;
            };
            match open_with_room(fleet, &file_key).await {
                Ok(Some(file)) => fanout.read(*slot, &file, wanted).await,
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

/// Open the slot file `key` with a background open, only when it exists.
/// `None` is no room under `max_open`. A file that a sibling process drives
/// gets a front handle: it reads the file, and sends no op.
///
/// An open that finds no room closes one file that only background work
/// used, and tries again. A bound keeps a busy fleet from holding the
/// relay.
async fn open_with_room(
    fleet: &HarvestFleet,
    key: &FleetDbKey,
) -> Result<Option<HarvestSqlite>, HarvestSqliteError> {
    for _ in 0..ROOM_TRIES {
        if let Some((file, _)) = fleet.open_existing_served(key).await? {
            return Ok(Some(file));
        }
        if !fleet.close_any_background().await {
            break;
        }
    }
    Ok(None)
}

/// Open the slot file `key` with a background open, only when it exists.
async fn open_slot(fleet: &HarvestFleet, key: &FleetDbKey) -> Located {
    match open_with_room(fleet, key).await {
        Ok(Some(file)) => Located::of(file, || Remote::slot_file(key)),
        Ok(None) => Located::Uninspected,
        Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => Located::Absent,
        // A sibling process or another host drives the file.
        Err(
            HarvestSqliteError::DrivenElsewhere { .. }
            | HarvestSqliteError::Fleet(FleetError::NotOwner { .. }),
        ) => Located::Elsewhere(Remote::slot_file(key)),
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
/// signal of `key`. Both reads use the reader of `file`, so a front handle
/// reads a file that a sibling process drives.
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
        .read(move |reader| reader.signal_key_holder(&name, &id, &key))
        .await?;
    Ok((run, held.is_some()))
}

/// The id of the inbox row of `request` to the run `target`. The target
/// is part of the id. So a by-id request that finds a new run posts a new
/// row, and each hop of an await has its own row.
fn inbox_id(request: &ExternalRequest, target: ExecutionId) -> String {
    format!("{}@{target}", request.delivery_id())
}

/// Wake the driver behind `own` with an empty job. The job runs a pass, and
/// the pass hands the pending requests of its file to the relay again. A
/// full queue needs no job: the driver is busy and passes soon.
fn poke(own: &mpsc::WeakSender<Command>) {
    if let Some(sender) = own.upgrade() {
        let job: Box<dyn FnOnce(&mut SqliteRuntime) + Send> = Box::new(|_| {});
        let _ = sender.try_send(Command::Run(job));
    }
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
