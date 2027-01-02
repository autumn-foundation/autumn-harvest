//! The decision cycles of the runs of unserved queues.
//!
//! See [`remote_decision`](crate::remote_decision) for the flow.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use autumn_harvest::activity_progress::ActivityProgressSink;
use autumn_harvest::event::ForkEffects;
use autumn_harvest::executor::LentCycle;
use autumn_harvest::frame::boxed;
use autumn_harvest::resident::Residency;
use autumn_harvest::{
    ActivityExecId, ExecutionId, WorkflowCommand, WorkflowEvent, WorkflowOutcome,
};
use serde_json::Value;

use crate::codec::user_error;
use crate::error::{SqliteError, SqliteResult};
use crate::history_cache::LoadedHistory;
use crate::history_cap::CapCheck;
use crate::remote_decision::{
    AdmittedLocal, DecisionAdmit, FrozenActivity, FrozenQuota, FrozenRun, FrozenRunQuota,
    FrozenTarget, FrozenTargetType, RecordedLocal, RemoteDecision, RemoteVerdict, WireCycle,
    WireOutcome,
};
use crate::remote_task::{RemoteKey, RemoteRunning};
use crate::remote_wire;
use crate::{store, worker};

use super::SqliteRuntime;
use super::cancel_seal::CANCEL_CLEANUP_EVENT_BUDGET;
use super::commands::{check_batch_shape, local_run_of};
use super::fork::fork_effects_refusal;
use super::loaded_cycle::{ColdDrive, Decided};
use super::local_activity::{AttemptEnd, record_local_attempt};
use super::outcome::RunState;
use super::schedule_activity::{ScheduleCall, frozen_activity};
use super::support::drive_span_meta;
use super::task_timeout::under_budget;

/// The runs that hold a concurrency slot, see
/// [`slot_holders`](Decisions::slot_holders).
pub(super) struct SlotHolders {
    /// The runs with a decision in flight that holds a slot. They hold it
    /// while open.
    pub(super) in_flight: Vec<String>,
    /// The runs with a held verdict or an admitted local activity. They
    /// hold the slot while `RUNNING`.
    pub(super) running: Vec<String>,
}

impl SlotHolders {
    /// Whether no run holds a slot.
    pub(super) const fn is_empty(&self) -> bool {
        self.in_flight.is_empty() && self.running.is_empty()
    }
}

/// What a decision read: the tail seq, the planned events and the cancel
/// request. A verdict applies only while the run still shows all three.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DecisionKey {
    /// The largest `seq` of the stored history.
    tail_seq: i64,
    /// The planned events, encoded.
    ingest: String,
    /// The reason of a pending cancel request.
    cancel: Option<String>,
}

impl DecisionKey {
    /// The key of a run with the stored history `base`, the plan `ingest`
    /// and the cancel request `cancel`.
    fn of(
        base: store::StoredMark,
        ingest: &worker::SignalIngest,
        cancel: Option<&str>,
    ) -> SqliteResult<Self> {
        let events: Vec<&WorkflowEvent> = ingest.events().collect();
        Ok(Self {
            tail_seq: base.next_seq.saturating_sub(1),
            ingest: serde_json::to_string(&events)?,
            cancel: cancel.map(ToOwned::to_owned),
        })
    }
}

/// The decision cycles of the runs of unserved queues.
#[derive(Default)]
pub(super) struct Decisions {
    /// Whether a run of an unserved queue goes to the market.
    market: bool,
    /// The published decisions that wait for a verdict, by run.
    outstanding: HashMap<ExecutionId, Outstanding>,
    /// The decisions that the next market pass publishes.
    outbox: Vec<RemoteDecision>,
    /// The key of each run whose last settled verdict appended nothing.
    /// A drive publishes no decision of such a run while its key stays the
    /// same. A signal, a due timer or a cancel changes the key. A run whose
    /// wait can end with no new event publishes with the same key.
    parked: HashMap<ExecutionId, DecisionKey>,
    /// The local activity of each run whose batch committed its schedule
    /// and ran no body. The next decision of the run admits that body.
    admitted: HashMap<ExecutionId, Admission>,
    /// The local activity of the batch that the settle in progress
    /// committed with no body. The settle then admits it.
    pub(super) admitting: Option<ActivityExecId>,
    /// The types that the verdict of the settle in progress froze for the
    /// runs that it starts. The settle installs them before its batch and
    /// takes them away after. `None` outside a remote settle.
    pub(super) frozen: Option<crate::frozen::FrozenRuns>,
    /// The target types that the last verdict of each run froze. A stall
    /// cut has no verdict, so its close reads these types. A target type
    /// that only the decider registers then keeps its policy.
    last_types: HashMap<ExecutionId, Vec<FrozenTargetType>>,
    /// Whether the first market sync did not adopt the claimed decisions
    /// yet. Until then each run with a concurrency key waits, and so does
    /// each run with an open local activity, see
    /// [`SqliteRuntime::expect_decision_adoption`].
    pub(super) adopting: bool,
}

/// A local activity whose body the next decision of its run runs.
///
/// An inline cycle commits the schedule of a local activity, then runs its
/// body. The attempts commit under the caps of that cycle. A remote settle
/// commits the schedule in the same way. The body runs on the decider of
/// the next decision, and its attempts commit under the same caps.
struct Admission {
    /// The activity of the `RunLocalActivity` command.
    activity_id: ActivityExecId,
    /// What the settle of the batch read: the caps of the attempts.
    read: Resume,
    /// Whether the admission holds the slot of its key. A pause gives the
    /// slot back. The body then waits until the slot gate admits it again.
    slot: bool,
}

impl Decisions {
    /// The waiting decision with the id `decision_id`.
    fn waiting(&self, decision_id: &str) -> Option<&Outstanding> {
        self.outstanding
            .values()
            .find(|outstanding| outstanding.decision.decision_id == decision_id)
    }

    /// The waiting decision with the id `decision_id`, to change.
    pub(super) fn waiting_mut(&mut self, decision_id: &str) -> Option<&mut Outstanding> {
        self.outstanding
            .values_mut()
            .find(|outstanding| outstanding.decision.decision_id == decision_id)
    }

    /// Remove and return the waiting decision with the id `decision_id`.
    /// A decision that a fresh one replaced is no longer waiting.
    pub(super) fn take(&mut self, decision_id: &str) -> Option<Outstanding> {
        let exec = self.waiting(decision_id)?.decision.exec_id;
        self.outstanding.remove(&exec)
    }

    /// Whether a published decision of `exec` waits for its verdict. A
    /// verdict that waits for the resume of its run counts too.
    pub(super) fn waits_for_verdict(&self, exec: ExecutionId) -> bool {
        self.outstanding.contains_key(&exec)
    }

    /// Drop the waiting decision of `exec` and its unpublished copy. The
    /// parked key and the admitted body of the run stay. The next drive
    /// then decides the run again.
    fn drop_waiting(&mut self, exec: ExecutionId) {
        self.outstanding.remove(&exec);
        self.outbox.retain(|decision| decision.exec_id != exec);
    }

    /// Drop the waiting decision of `exec` and its unpublished copy. A
    /// closed or erased run calls it, so the market sync deletes its row.
    pub(super) fn forget(&mut self, exec: ExecutionId) {
        self.outstanding.remove(&exec);
        self.last_types.remove(&exec);
        self.parked.remove(&exec);
        self.admitted.remove(&exec);
        self.outbox.retain(|decision| decision.exec_id != exec);
    }

    /// Keep `types`, which a verdict of `exec` froze. A verdict that froze
    /// no type keeps the types of the verdict before it.
    fn remember_types(&mut self, exec: ExecutionId, types: &[FrozenTargetType]) {
        if !types.is_empty() {
            self.last_types.insert(exec, types.to_vec());
        }
    }

    /// The target types that the last verdict of `exec` froze.
    pub(super) fn last_types(&self, exec: ExecutionId) -> Vec<FrozenTargetType> {
        self.last_types.get(&exec).cloned().unwrap_or_default()
    }

    /// The runs other than `exec` that hold a concurrency slot. `None`
    /// when `exec` holds one itself.
    ///
    /// A decision in flight holds the slot of a run in any open state, as
    /// a claimed Postgres workflow task does. A verdict that waits for the
    /// resume of its run and an admitted local activity hold it only while
    /// the run is `RUNNING`. A paused Postgres run holds no claimed task.
    ///
    /// A pause takes the slot from an admitted local activity. After the
    /// resume, the run counts toward no slot until the gate admits it
    /// again. A Postgres task of a resumed run also passes the key gate of
    /// its claim again.
    ///
    /// A published decision holds its slot until the market reports its row
    /// unclaimed, or until its claim goes back. It holds the slot again once
    /// the driver admits a claim of it. A decision with no slot admission
    /// holds its slot until it settles, see [`Outstanding::holds_slot`].
    pub(super) fn slot_holders(&self, exec: ExecutionId) -> Option<SlotHolders> {
        let holds = self
            .outstanding
            .get(&exec)
            .is_some_and(Outstanding::holds_slot);
        if holds
            || self
                .admitted
                .get(&exec)
                .is_some_and(|admission| admission.slot)
        {
            return None;
        }
        let ids = |runs: Vec<&ExecutionId>| {
            let mut ids: Vec<String> = runs.into_iter().map(ToString::to_string).collect();
            ids.sort_unstable();
            ids
        };
        let (held, in_flight): (Vec<_>, Vec<_>) = self
            .outstanding
            .iter()
            .filter(|(_, outstanding)| outstanding.holds_slot() || outstanding.held)
            .partition(|(_, outstanding)| outstanding.held);
        let running = held
            .into_iter()
            .map(|(run, _)| run)
            .chain(
                self.admitted
                    .iter()
                    .filter(|(_, admission)| admission.slot)
                    .map(|(run, _)| run),
            )
            .collect();
        Some(SlotHolders {
            in_flight: ids(in_flight.into_iter().map(|(run, _)| run).collect()),
            running: ids(running),
        })
    }

    /// The runs whose admitted local activity holds a slot of its key.
    pub(super) fn slot_admissions(&self) -> Vec<ExecutionId> {
        self.admitted
            .iter()
            .filter(|(_, admission)| admission.slot)
            .map(|(run, _)| *run)
            .collect()
    }

    /// Take the slot from the admitted local activity of `exec`. A pause
    /// calls it, so a resumed run passes the slot gate again.
    pub(super) fn release_admitted_slot(&mut self, exec: ExecutionId) {
        if let Some(admission) = self.admitted.get_mut(&exec) {
            admission.slot = false;
        }
    }

    /// Whether `exec` has an admitted local activity that a pause took the
    /// slot from.
    pub(super) fn admission_lacks_slot(&self, exec: ExecutionId) -> bool {
        self.admitted
            .get(&exec)
            .is_some_and(|admission| !admission.slot)
    }

    /// Give the slot back to the admitted local activity of `exec`, once
    /// the slot gate admits it again.
    pub(super) fn regain_admitted_slot(&mut self, exec: ExecutionId) {
        if let Some(admission) = self.admitted.get_mut(&exec) {
            admission.slot = true;
        }
    }

    /// Put back the decision of a verdict that did not settle, so that the
    /// same verdict settles on the next try.
    fn keep(&mut self, outstanding: Outstanding) {
        self.outstanding
            .insert(outstanding.decision.exec_id, outstanding);
    }
}

/// What the verdict of a remote cycle carries for its settle.
///
/// The deciding process does each step that reads a type registration or
/// runs user code. So the settle reads no registration of the driver.
pub(super) struct Recorded {
    /// The frozen defaults of each scheduled activity, by activity.
    frozen: HashMap<ActivityExecId, FrozenActivity>,
    /// The attempts of the local activity of the batch.
    pub(super) local: Option<RecordedLocal>,
    /// The quota of the type of the run, as the decider registers it.
    /// `None` for a verdict of an older process.
    pub(super) run_quota: Option<FrozenRunQuota>,
}

impl Recorded {
    /// The recorded steps of a verdict.
    fn of(
        frozen: Vec<FrozenActivity>,
        local: Option<RecordedLocal>,
        run_quota: Option<FrozenRunQuota>,
    ) -> Self {
        Self {
            frozen: frozen
                .into_iter()
                .map(|frozen| (frozen.activity_id, frozen))
                .collect(),
            local,
            run_quota,
        }
    }

    /// The frozen defaults of the activity that `cmd` schedules.
    pub(super) fn frozen_of(&self, cmd: &WorkflowCommand) -> Option<&FrozenActivity> {
        let WorkflowCommand::ScheduleActivity { activity_id, .. } = cmd else {
            return None;
        };
        self.frozen.get(activity_id)
    }
}

/// The decision of a decided remote cycle, with its opened input and
/// headers.
#[derive(Clone, Copy)]
struct DecidedRemote<'a> {
    /// The decision.
    decision: &'a RemoteDecision,
    /// The plain input of the run.
    input: &'a Value,
    /// The plain context headers of the run.
    headers: &'a HashMap<String, String>,
    /// The effects of the last fork marker of the history, if any.
    fork: Option<ForkEffects>,
    /// Where the live chunks of the local activity of the cycle go.
    progress: Option<&'a std::sync::Arc<dyn ActivityProgressSink>>,
}

/// One published decision that waits for its verdict.
pub(super) struct Outstanding {
    /// The published decision.
    pub(super) decision: RemoteDecision,
    /// What the decision read.
    key: DecisionKey,
    /// The last write of the claimant that the driver saw, and the clock of
    /// the driver when it saw that write first.
    pub(super) beat: Option<Beat>,
    /// The batch of a verdict whose settle committed it and then failed.
    /// The next try appends only the local attempts that history lacks.
    resume: Option<Resume>,
    /// Whether the verdict came back and waits for the resume of its
    /// paused run or of its held queue. No decider then holds the decision.
    held: bool,
    /// Whether the decision holds a slot of the concurrency key of its run,
    /// see [`Decisions::slot_holders`].
    slot: bool,
    /// Whether a cut verdict of the decision counted its strike, and then
    /// failed its seal. The retry of the verdict counts nothing again.
    cut_counted: bool,
}

impl Outstanding {
    /// Whether the decision holds a slot of the concurrency key of its run.
    ///
    /// A decision with no [`RemoteDecision::slot_admission`] always holds
    /// it. An older driver publishes such a decision for a keyed run. Its
    /// claim decides at once, so the driver cannot hold that claim back.
    /// So the decision keeps its slot while its row is pending, at a claim
    /// and through a return. A run with no key counts toward no key, so
    /// the rule changes nothing for its decision.
    const fn holds_slot(&self) -> bool {
        self.slot || !self.decision.slot_admission
    }
}

/// What the settle of a verdict read before its batch committed.
///
/// A settle commits the batch first, then each local attempt in its own
/// transaction, as an inline cycle does. A failure between those commits
/// leaves the batch stored. The retry then checks the attempts against
/// the caps of the first try.
#[derive(Clone)]
struct Resume {
    /// The stored history before the batch.
    base: store::StoredMark,
    /// The count of the planned events that the batch appended.
    ingested: usize,
    /// The end of the cleanup budget of a cancel that the settle read.
    budget_end: Option<usize>,
    /// The reason of the cancel that the settle read.
    cancel_reason: Option<String>,
}

/// How the settle of one verdict ended.
enum Settled {
    /// The verdict committed, and the run is now in this state.
    Done(RunState),
    /// The verdict read a tail that the run no longer shows.
    Stale,
    /// The run is paused, or its queue is held. The verdict waits for the
    /// resume.
    Held,
}

/// One sighting of the last write of a claimant to its decision claim.
#[derive(Debug, Clone, Copy)]
pub(super) struct Beat {
    /// The last write of the claimant, as the market row holds it.
    pub(super) beat: i64,
    /// The clock of the driver at the first sighting of `beat`, in epoch
    /// milliseconds.
    pub(super) seen_at: i64,
}

/// The planned events and the cancel request that a settle applies.
type SettleView = (worker::SignalIngest, Option<(String, usize)>);

/// What a settle compares with the read of a decision.
#[derive(Clone, Copy)]
struct ReadView<'a> {
    /// The decision.
    decision: &'a RemoteDecision,
    /// What the decision read.
    key: &'a DecisionKey,
    /// The largest `seq` of the stored history now.
    tail_seq: i64,
    /// The stored history now.
    events: &'a [WorkflowEvent],
    /// The cancel request now.
    cancel: Option<&'a (String, usize)>,
}

impl SqliteRuntime {
    /// Send the decision cycles of the unserved queues to the market.
    ///
    /// Off by default. With it on and a served queue list, a drive of a run
    /// on another queue publishes a [`RemoteDecision`] and waits. With it
    /// off, such a run waits for a process that serves its queue, as a
    /// Postgres run of a queue that no worker polls. The plugin turns it on
    /// when the fleet has a task market.
    pub const fn set_decision_market(&mut self, on: bool) {
        self.remote_decisions.market = on;
    }

    /// Whether a run with `config` is decided by another process.
    ///
    /// - This runtime has a served queue list, and the list does not hold
    ///   the queue of the run.
    /// - Or the worker build of this runtime may not run the build of the
    ///   run. A Postgres worker also leaves such a workflow task to a
    ///   worker of a compatible build.
    pub(super) fn decides_elsewhere(&self, config: &store::RunConfig) -> SqliteResult<bool> {
        let queue = config.queue();
        let unserved = self.served_queues.as_deref().is_some_and(|served| {
            serde_json::from_str::<Vec<String>>(served)
                .is_ok_and(|served| !served.iter().any(|name| name == queue))
        });
        Ok(unserved || !self.runs_build_of(config)?)
    }

    /// Take the decisions that wait for their publish. A decision of a run
    /// that closed since its publish stays out.
    pub fn take_remote_decisions(&mut self) -> Vec<RemoteDecision> {
        if let Err(error) = self.forget_closed_decisions() {
            tracing::warn!(%error, "harvest-sqlite cannot read the runs of its decisions");
        }
        std::mem::take(&mut self.remote_decisions.outbox)
    }

    /// The fence and the publish time of each decision that waits for its
    /// verdict.
    ///
    /// A decision of a run that is no longer live is dropped first, as a
    /// Postgres close fails the open workflow task of its run. So the
    /// market sync deletes its row, with the input and the history.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn remote_decisions_running(&mut self) -> SqliteResult<Vec<RemoteRunning>> {
        self.forget_closed_decisions()?;
        let mut running = Vec::new();
        let mut held_queues: HashMap<&str, bool> = HashMap::new();
        for outstanding in self.remote_decisions.outstanding.values() {
            let exec = outstanding.decision.exec_id;
            let queue = outstanding.decision.queue.as_str();
            let held = match held_queues.entry(queue) {
                Entry::Occupied(seen) => *seen.get(),
                Entry::Vacant(slot) => {
                    *slot.insert(crate::dispatch_pause::queue_held(&self.conn, queue)?)
                }
            };
            running.push(RemoteRunning {
                key: outstanding.decision.key(),
                published_at: outstanding.decision.published_at,
                schedule_to_start_at: None,
                schedule_to_close_at: None,
                builds: crate::build_routing::allowed_builds_of_run(&self.conn, exec)?,
                admitted: false,
                held,
                priority: None,
            });
        }
        Ok(running)
    }

    /// Drop each waiting or parked decision and each admission whose run
    /// is no longer live.
    fn forget_closed_decisions(&mut self) -> SqliteResult<()> {
        let mut closed = Vec::new();
        let decisions = &self.remote_decisions;
        let waiting = decisions
            .outstanding
            .keys()
            .chain(decisions.parked.keys())
            .chain(decisions.admitted.keys())
            .chain(decisions.last_types.keys());
        for &exec in waiting {
            let live = match store::execution_state(&self.conn, exec) {
                Ok(state) => crate::pause::is_live(&state),
                Err(crate::SqliteError::ExecutionNotFound(_)) => false,
                Err(error) => return Err(error),
            };
            if !live {
                closed.push(exec);
            }
        }
        for exec in closed {
            self.remote_decisions.forget(exec);
        }
        Ok(())
    }

    /// Drop each unpublished decision of a run on `queue`. A queue hold
    /// calls it. No decider can hold such a decision, so the run publishes
    /// again after the release, as a Postgres task of a held queue waits.
    pub(super) fn withdraw_unpublished_decisions(&mut self, queue: &str) {
        let decisions = &mut self.remote_decisions;
        let held: Vec<ExecutionId> = decisions
            .outbox
            .iter()
            .filter(|decision| decision.queue == queue)
            .map(|decision| decision.exec_id)
            .collect();
        for exec in held {
            decisions.drop_waiting(exec);
        }
    }

    /// Drop the decision of `key`, whose pending row the market withdrew
    /// because a hold holds the queue of its run. Returns `false` when it
    /// no longer waits.
    ///
    /// A Postgres claim takes no workflow task of a held queue. The market
    /// does not read the holds of a file, so its sync takes the row away
    /// and calls this. No decider holds the decision, so no body runs. The
    /// next drive after the release publishes again.
    pub fn withdraw_held_decision(&mut self, key: &RemoteKey) -> bool {
        let Some(exec) = self
            .remote_decisions
            .waiting(&key.task_id)
            .map(|outstanding| outstanding.decision.exec_id)
        else {
            return false;
        };
        self.remote_decisions.drop_waiting(exec);
        true
    }

    /// Drop the waiting decision of `exec`. A close or an erasure of the
    /// run calls it.
    pub(super) fn forget_remote_decision(&mut self, exec: ExecutionId) {
        self.remote_decisions.forget(exec);
    }

    /// Drop the admission of `exec` after an inline cycle that ended in
    /// `state`, once history shows its local activity as resolved.
    ///
    /// An inline cycle runs an open local activity itself. A returned claim
    /// or a change of the config can send a run with an admission to such
    /// a cycle. The admission then holds no body. Without this drop, it
    /// holds the slot of its key in each later wait of the run, such as a
    /// timer. A Postgres run in such a wait holds no claimed workflow task.
    /// An ended run drops its admission at once. A run without an admission
    /// sends no query.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub(super) fn settle_inline_admission(
        &mut self,
        exec: ExecutionId,
        state: &RunState,
    ) -> SqliteResult<()> {
        let Some(activity_id) = self
            .remote_decisions
            .admitted
            .get(&exec)
            .map(|admission| admission.activity_id)
        else {
            return Ok(());
        };
        if !state.ends_run() {
            let loaded = self.history_cache.load(&self.conn, exec)?;
            let open = local_progress(&loaded.events, activity_id).is_some();
            self.history_cache.keep(exec, loaded);
            if open {
                return Ok(());
            }
        }
        self.remote_decisions.admitted.remove(&exec);
        Ok(())
    }

    /// The cycle of a run that another process decides.
    ///
    /// The drive publishes one decision for each tail of the run, then
    /// waits. A run whose tail did not move since the last publish waits
    /// with no new decision.
    pub(super) fn publish_remote_cycle(
        &mut self,
        exec: ExecutionId,
        now: i64,
        row: store::CycleRow,
    ) -> SqliteResult<RunState> {
        // A due timer fires here, as the drain of a settle fires it. So a
        // parked run wakes at its timer, and the decision reads the event.
        // A decision that waits keeps its tail, so its verdict can settle.
        if !self.remote_decisions.outstanding.contains_key(&exec) {
            worker::fire_due_timers(&mut self.conn, exec, now, &self.commit_sync)?;
        }
        let mut loaded = self.history_cache.load(&self.conn, exec)?;
        self.record_first_cycle(exec, &row.workflow_name, row.start_pending)?;
        // A workflow that a local cycle parked never resumes here.
        loaded.residence = None;
        let result = self.publish_loaded(exec, now, row, &loaded);
        self.close_open_cycle(exec, now, result, loaded)
    }

    /// The body of [`publish_remote_cycle`](Self::publish_remote_cycle).
    fn publish_loaded(
        &mut self,
        exec: ExecutionId,
        now: i64,
        row: store::CycleRow,
        loaded: &LoadedHistory,
    ) -> SqliteResult<RunState> {
        // Issue #2021: the cleanup of a cancel has a bounded budget, as in a
        // local cycle.
        if let Some((reason, from)) = &row.cancel
            && loaded.events.len().saturating_sub(*from) >= CANCEL_CLEANUP_EVENT_BUDGET
        {
            return self.seal_cancelled(exec, reason, None, now);
        }
        // A published decision is never replaced. Its claimant can run a
        // local activity, so a second decision would run that body twice.
        // A Postgres run also has one workflow task at a time. The input
        // that arrives meanwhile waits for the next decision.
        if self.remote_decisions.outstanding.contains_key(&exec) {
            return Ok(RunState::WaitingDelivery);
        }
        let base = loaded.mark();
        let ingest = self.plan_ingest(exec, now, loaded.events.len(), base.bytes)?;
        let cancel_reason = row.cancel.as_ref().map(|(reason, _)| reason.clone());
        let key = DecisionKey::of(base, &ingest, cancel_reason.as_deref())?;
        // A parked run waits for a new event, as a Postgres run that waits
        // gets no workflow task until one arrives. Some waits end with no
        // new event, see `parked_wait_can_end`. Such a run publishes again.
        if let Some(parked) = self.remote_decisions.parked.get(&exec) {
            if *parked == key && !self.parked_wait_can_end(exec, now, &loaded.events)? {
                return Ok(RunState::WaitingDelivery);
            }
            self.remote_decisions.parked.remove(&exec);
        }
        // With no market, no publish reaches a serving process.
        if !self.remote_decisions.market {
            return Ok(RunState::WaitingDelivery);
        }
        // A run whose concurrency key is full publishes nothing. It tries
        // again on the next pass, see `decision_slots`.
        if self.workflow_slot_taken(exec, &row.workflow_name)? {
            return Ok(RunState::WaitingDelivery);
        }
        let (execution_timeout, deadline_at) = row.config.context_deadline();
        let builds = row
            .config
            .assigned_build()
            .map(|build| crate::build_routing::allowed_builds(&self.conn, build))
            .transpose()?;
        let published_at = (self.now_fn)().as_millisecond();
        // The market row holds the envelopes that the file holds. So each
        // payload is sealed here, and only a serving process opens it.
        let codecs = &self.payload_codecs;
        let input: serde_json::Value = serde_json::from_str(&row.input_json)?;
        let input = codecs.encode_column(&input).map_err(user_error)?;
        let history = remote_wire::seal_events(codecs, &loaded.events).map_err(user_error)?;
        let planned = remote_wire::seal_events(codecs, ingest.events()).map_err(user_error)?;
        let context_headers = row
            .context_headers
            .as_ref()
            .map(|headers| codecs.encode_headers(headers))
            .transpose()
            .map_err(user_error)?;
        let admitted_local = self.admitted_local(exec, &row.workflow_name, &loaded.events)?;
        // A claim of a keyed decision waits for its admission, see
        // `admit_remote_decision`.
        let slot_admission = self.slot_limit(exec, &row.workflow_name)?.is_some();
        // The decider freezes the type of each target that a terminal
        // outcome fires, so it needs the triggers of the type.
        let triggers = crate::completion_trigger::load_by_source(&self.conn, &row.workflow_name)?;
        let claim_order =
            crate::fairness::run_claim_order(&self.conn, &exec.to_string(), row.config.queue())?;
        let decision = RemoteDecision {
            decision_id: RemoteDecision::id_of(exec, key.tail_seq),
            exec_id: exec,
            workflow_name: row.workflow_name,
            workflow_id: row.workflow_id,
            queue: row.config.queue().to_owned(),
            input,
            history,
            ingest: planned,
            tail_seq: key.tail_seq,
            cancel_reason,
            parent: row.parent,
            now,
            execution_timeout_ms: execution_timeout
                .map(|timeout| i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX)),
            deadline_at: deadline_at.map(jiff::Timestamp::as_millisecond),
            first_deadline_at: row.config.earliest_deadline().map(|(at, _)| at),
            context_headers,
            context_shard: self.id_mint().context_shard(),
            published_at,
            builds,
            task_budget_ms: Some(self.published_task_budget_ms()),
            admits_locals: true,
            admitted_local,
            triggers,
            slot_admission,
            claim_order,
            min_revision: crate::remote_decision::DECIDER_REVISION,
        };
        self.remote_decisions.outbox.push(decision.clone());
        self.remote_decisions.outstanding.insert(
            exec,
            Outstanding {
                decision,
                key,
                beat: None,
                resume: None,
                held: false,
                slot: true,
                cut_counted: false,
            },
        );
        Ok(RunState::WaitingDelivery)
    }

    /// The local activity whose body the next decision of `exec` runs, with
    /// the room of its caps. `events` is the stored history.
    ///
    /// An admission of an activity that history no longer shows as open
    /// goes.
    fn admitted_local(
        &mut self,
        exec: ExecutionId,
        workflow_type: &str,
        events: &[WorkflowEvent],
    ) -> SqliteResult<Option<AdmittedLocal>> {
        let Some(admission) = self.remote_decisions.admitted.get(&exec) else {
            return Ok(None);
        };
        let activity_id = admission.activity_id;
        if local_progress(events, activity_id).is_none() {
            self.remote_decisions.admitted.remove(&exec);
            return Ok(None);
        }
        let room = self
            .attempt_caps(&admission.read, workflow_type)
            .room(&self.conn, exec)?;
        Ok(Some(AdmittedLocal { activity_id, room }))
    }

    /// The caps that the local attempts of a batch commit under. `read` is
    /// what the settle of the batch read.
    fn attempt_caps<'a>(&self, read: &Resume, workflow_type: &'a str) -> CapCheck<'a> {
        CapCheck::decision(
            self.cancel_policy(read.budget_end),
            read.base,
            read.ingested,
            workflow_type,
        )
    }

    /// True when a wait of the parked run `exec` can end now, with no new
    /// event in its history `events`.
    ///
    /// An inline cycle tries each such wait again on each pass. Postgres
    /// wakes the waiter instead. Three waits end with no new event:
    ///
    /// - A mutex release. Only the first waiter of a free key reads `true`,
    ///   so the FIFO order holds.
    /// - The close of a run that an open await names.
    /// - A task that this driver can claim now. Its backoff ended, its rate
    ///   limit has a token again, or an operator resumed it.
    ///
    /// Each check reads one run, so a pass reads only the runs that it
    /// drives. A task that a concurrency cap or a cost hold skips does not
    /// end the wait, see [`Self::has_startable_task`]. So such a run
    /// publishes no decision on each pass. It publishes again once the cap
    /// frees or the hold ends.
    fn parked_wait_can_end(
        &self,
        exec: ExecutionId,
        now: i64,
        events: &[WorkflowEvent],
    ) -> SqliteResult<bool> {
        Ok(crate::mutex::can_grant(&self.conn, exec)?
            || crate::composition::has_ended_await(&self.conn, events)?
            || self.has_startable_task(exec, now)?)
    }

    /// True when `exec` has a ready task that an inline claim at `now`
    /// does not skip.
    ///
    /// The read takes the ready tasks of the run in claim order, as the
    /// claim reads them. It asks the gates of the claim with no token: a
    /// full concurrency key and a cost hold skip a task. A Postgres task of a
    /// full key or a held type gets no claim either, so its run waits for no
    /// workflow task. Each other verdict is work for a drive: a take, a park
    /// for the labels, or a rate limit wait. The read writes nothing.
    fn has_startable_task(&self, exec: ExecutionId, now: i64) -> SqliteResult<bool> {
        let mut after = -1;
        while let Some((seq, task)) = crate::queue::next_ready_task(
            &self.conn,
            exec,
            now,
            after,
            self.served_queues.as_deref(),
            &self.worker_build,
            None,
        )? {
            after = seq;
            let gates = crate::dispatch::Gates {
                labels: self.worker_labels.as_ref(),
                rate: None,
                take_token: false,
                cost_held: crate::dispatch::cost_holds(self.cost_hold.as_ref(), &task.name),
            };
            if !matches!(
                crate::dispatch::gate(&self.conn, &task, &gates, now)?,
                crate::dispatch::Verdict::Skip | crate::dispatch::Verdict::KeyFull
            ) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Run the cycle of `decision` with the core executor, as a serving
    /// process of its queue.
    ///
    /// The runtime reads no file for it. It needs only the registered
    /// workflow type. A type that this process does not register gives a
    /// failed task, as a cycle with no body does.
    ///
    /// The codecs of the runtime open the payloads of the decision in
    /// memory, and they seal each command payload of the verdict. A payload
    /// that does not open gives a failed task too.
    ///
    /// A local activity of the cycle sends its live chunks to the progress
    /// sink of this runtime. A serving process that relays them to the
    /// driver of the file calls [`Self::decide_remote_relaying`].
    pub async fn decide_remote(&mut self, decision: &RemoteDecision) -> RemoteVerdict {
        let progress = self.activity_progress_sink();
        self.decide_remote_relaying(decision, progress).await
    }

    /// As [`Self::decide_remote`], with `progress` as the sink of the live
    /// chunks of the local activity of the cycle.
    ///
    /// The stream hub of the run lives on the driver of its file. So a
    /// serving process gives a relay here. The task market carries each
    /// chunk to the driver, as it carries the chunks of a remote activity.
    /// `None` drops the chunks.
    pub async fn decide_remote_relaying(
        &mut self,
        decision: &RemoteDecision,
        progress: Option<std::sync::Arc<dyn ActivityProgressSink>>,
    ) -> RemoteVerdict {
        let handler = self.workflows.get(&decision.workflow_name).copied();
        let opened = handler.map(|handler| {
            remote_wire::open_decision(&self.payload_codecs, decision)
                .map(|opened| (handler, opened))
        });
        let cycle = match opened {
            Some(Err(error)) => self.failed_verdict(
                decision,
                format!(
                    "the remote decision could not be decoded: {}",
                    autumn_harvest::codec_rotation::sweep_error_kind(&error)
                ),
            ),
            Some(Ok((handler, opened))) => {
                let mut span_meta = drive_span_meta(
                    &decision.workflow_name,
                    &decision.workflow_id,
                    decision.cancel_reason.clone(),
                    decision.parent,
                    decision.now,
                    decision.context_shard,
                );
                span_meta.execution_timeout = decision
                    .execution_timeout_ms
                    .map(jiff::SignedDuration::from_millis);
                span_meta.deadline_at = decision
                    .deadline_at
                    .map(autumn_harvest::time::from_millisecond_clamped);
                decision.queue.clone_into(&mut span_meta.queue_name);
                let remote_wire::OpenDecision {
                    input,
                    history: mut lent,
                    ingest,
                    context_headers,
                } = opened;
                lent.extend(ingest);
                // The executor takes the history, so the fork marker is read
                // first. The steps after the drive refuse a recorded fork.
                let fork =
                    autumn_harvest::fork_plan::fork_marker(&lent).map(|(_, effects)| effects);
                // The steps after the drive read the input and the headers
                // again.
                let plain_input = input.clone();
                let headers = context_headers.clone();
                let drive = ColdDrive {
                    exec: decision.exec_id,
                    lent,
                    handler,
                    input,
                    span_meta,
                    workflow_name: decision.workflow_name.clone(),
                    context_headers,
                    keep: false,
                    counted: None,
                };
                // The budget bounds the poll of the body, on the clock of
                // this process. So no time in the market or on the network
                // counts, as a Postgres worker measures its own dispatch.
                let budget = self.remote_task_budget(decision);
                match under_budget(budget, boxed(|| self.cold_cycle(drive))).await {
                    Ok(cycle) => {
                        let decided = DecidedRemote {
                            decision,
                            input: &plain_input,
                            headers: &headers,
                            fork,
                            progress: progress.as_ref(),
                        };
                        boxed(|| self.record_remote_steps(decided, cycle)).await
                    }
                    Err(cut) => self.cut_verdict(decision, cut),
                }
            }
            None => self.failed_verdict(
                decision,
                format!(
                    "workflow type {} is not registered on this worker",
                    decision.workflow_name
                ),
            ),
        };
        let verdict = RemoteVerdict {
            decision_id: decision.decision_id.clone(),
            exec_id: decision.exec_id,
            tail_seq: decision.tail_seq,
            worker_id: self.worker_id.clone(),
            cycle,
            revision: crate::remote_decision::DECIDER_REVISION,
            build: self.worker_build.clone(),
        };
        remote_wire::seal_verdict(&self.payload_codecs, verdict)
    }

    /// The wire form of a decided `cycle`, with the steps that read a type
    /// registration or run user code.
    ///
    /// - Each scheduled activity that this process registers gets its
    ///   frozen defaults.
    /// - The first local activity of the batch runs here, as a Postgres
    ///   worker runs it inline. The verdict carries its attempts.
    /// - A recorded fork runs no local activity that its record cannot
    ///   serve. The settle of the driver fails the run with the same rule,
    ///   as an inline cycle fails it before the body runs.
    ///
    /// So the driver settles the verdict with no registration of its own. A
    /// local activity that this process does not register fails the task,
    /// as a workflow type that it does not register does.
    async fn record_remote_steps(
        &mut self,
        decided: DecidedRemote<'_>,
        cycle: LentCycle,
    ) -> WireCycle {
        let commands: &[WorkflowCommand] = match &cycle.outcome {
            WorkflowOutcome::Suspended { commands } => commands,
            _ => &[],
        };
        let decision = decided.decision;
        let frozen = match self.frozen_defaults(commands, decided.input) {
            Ok(frozen) => frozen,
            Err(error) => {
                return self.failed_verdict(
                    decision,
                    format!("the remote decision could not resolve its activity defaults: {error}"),
                );
            }
        };
        // The settle refuses this cycle before the batch applies. So no
        // body runs here, and no registration of the body is needed.
        let refused = fork_effects_refusal(decided.fork, &cycle.outcome, &cycle.pending).is_some();
        let local = match self.first_local_activity(decision, commands) {
            _ if refused => None,
            Ok(local) => local,
            Err(error) => return self.failed_verdict(decision, error),
        };
        let targets = match self.frozen_targets(decision, &cycle.outcome) {
            Ok(targets) => targets,
            Err(error) => {
                return self.failed_verdict(
                    decision,
                    format!(
                        "the remote decision could not resolve the targets of its triggers: {error}"
                    ),
                );
            }
        };
        let mut wire = match WireCycle::of(cycle.outcome, cycle.pending) {
            Ok(wire) => wire,
            Err(error) => return self.failed_verdict(decision, error),
        };
        wire.frozen = frozen;
        wire.run_quota = Some(self.frozen_run_quota(&decision.workflow_name));
        wire.runs = match self.frozen_runs(&wire) {
            Ok(runs) => runs,
            Err(error) => {
                return self.failed_verdict(
                    decision,
                    format!(
                        "the remote decision could not resolve the types of its new runs: {error}"
                    ),
                );
            }
        };
        wire.targets = targets;
        wire.target_types = self.frozen_target_types(decision);
        if let Some(run) = local {
            wire.local = Some(boxed(|| self.run_remote_local(decided, run)).await);
        }
        wire
    }

    /// A failed task for `decision` with `error`. It carries the frozen
    /// target of each trigger for each close that the settle can seal.
    ///
    /// The settle of a failed task seals `CANCELLED` under a pending cancel,
    /// and `TIMED_OUT` past a deadline. So the decider freezes those targets
    /// too, as for any other outcome. A target whose keys do not resolve
    /// freezes nothing. The task fails all the same.
    fn failed_verdict(&self, decision: &RemoteDecision, error: String) -> WireCycle {
        let outcome = WorkflowOutcome::TaskFailed {
            error: error.clone(),
        };
        let targets = self.frozen_targets(decision, &outcome).unwrap_or_default();
        let mut wire = WireCycle::task_failed(error);
        wire.targets = targets;
        wire.target_types = self.frozen_target_types(decision);
        wire
    }

    /// A cycle of `decision` whose body passed the budget `cut`.
    ///
    /// A cut at the strike threshold fails the run, and the failure fires
    /// the triggers. So the cycle carries the frozen policy of each target
    /// type. It carries no frozen target, because the driver writes the
    /// error of the failure.
    fn cut_verdict(&self, decision: &RemoteDecision, cut: std::time::Duration) -> WireCycle {
        let mut wire = WireCycle::cut(cut);
        wire.target_types = self.frozen_target_types(decision);
        wire
    }

    /// The frozen policy of each target type of the triggers of `decision`
    /// that this process registers, with no state and no input.
    ///
    /// The settle can seal a close that no frozen target plans, such as a
    /// history cap failure. A trigger of another state then has no frozen
    /// target. The driver reads this policy for such a fire, and resolves
    /// the keys of its input with the key expressions of the policy.
    fn frozen_target_types(&self, decision: &RemoteDecision) -> Vec<FrozenTargetType> {
        let mut types: Vec<FrozenTargetType> = Vec::new();
        for trigger in &decision.triggers {
            let name = trigger.target_workflow_name.as_str();
            if types.iter().any(|ty| ty.policy.workflow_name == name) {
                continue;
            }
            if let Some((policy, input_schema)) = self.target_registration(name) {
                types.push(policy.freeze_type(name, input_schema));
            }
        }
        types
    }

    /// The policy and the input schema of the target type `name`. `None`
    /// for a type that this process does not register, or for a DAG.
    fn target_registration(
        &self,
        name: &str,
    ) -> Option<(super::spec::WorkflowPolicy, Option<Value>)> {
        let policy = self.workflow_policies.get(name)?;
        if !self.workflows.contains_key(name) || self.dags.contains_key(name) {
            return None;
        }
        let input_schema = self
            .workflow_infos
            .get(name)
            .and_then(|info| info.input_schema)
            .map(|schema| schema());
        Some((policy, input_schema))
    }

    /// The frozen target of each trigger of `decision` for each close that
    /// the settle of `outcome` can seal. Only a target type that this
    /// process registers has one.
    ///
    /// The closes come from the rule of the settle, see `sealed_close`. A
    /// pending cancel seals `CANCELLED` over a body that completed or failed
    /// in its cleanup. A deadline that passes before the settle seals
    /// `TIMED_OUT` over any outcome. So each trigger can freeze a target for
    /// each close. The timeout closes come first, and the close of the
    /// outcome comes last, see [`WireCycle::targets`].
    ///
    /// The plan is the shared `plan_trigger_fire`, with the schema of this
    /// process. Each target keeps the schema, so the fire of the driver
    /// refuses the same input. A plan that starts the target also freezes
    /// its type, with the keys and the digest of the planned input. Each
    /// target keeps the planned error too, so a close with another error
    /// reads none. A fire that plans another input reads no frozen keys.
    ///
    /// # Errors
    ///
    /// Returns an error of the key resolution of a close that the outcome
    /// seals, other than a refused quota key. The decision then fails, so no
    /// target starts with a type that this process did not freeze. A close
    /// that the settle may not reach freezes nothing on such an error. So a
    /// run that does not reach that close never fails for it.
    fn frozen_targets(
        &self,
        decision: &RemoteDecision,
        outcome: &WorkflowOutcome,
    ) -> SqliteResult<Vec<FrozenTarget>> {
        use autumn_harvest::completion_trigger::{
            FirePlan, FireSkipReason, FireSource, plan_trigger_fire,
        };

        use super::sealed_close::{SealedClose, sealed_close, timeout_closes};

        let child = decision.parent.is_some();
        let mut closes: Vec<(SealedClose<'_>, bool)> = timeout_closes(
            &decision.workflow_name,
            decision.deadline_at,
            decision.first_deadline_at,
        )
        .into_iter()
        .map(|close| (close, false))
        .collect();
        if let Some(close) = sealed_close(outcome, decision.cancel_reason.as_deref(), child) {
            let certain = !matches!(outcome, WorkflowOutcome::Suspended { .. });
            closes.push((close, certain));
        }
        let mut targets = Vec::new();
        for (close, certain) in &closes {
            let source = FireSource {
                exec_id: decision.exec_id,
                workflow_id: &decision.workflow_id,
                workflow_name: &decision.workflow_name,
                error: close.error.as_deref(),
            };
            for trigger in &decision.triggers {
                let name = trigger.target_workflow_name.as_str();
                // A type that this process does not register has nothing to freeze.
                let Some((policy, input_schema)) = self.target_registration(name) else {
                    continue;
                };
                let plan = plan_trigger_fire(trigger, close.state, close.output, &source, || {
                    input_schema.clone()
                });
                let run = match plan {
                    FirePlan::Start { input, .. } => match policy.freeze(None, name, &input) {
                        Ok(run) => Some(run),
                        Err(error) if *certain => return Err(error),
                        Err(_) => continue,
                    },
                    // A trigger of another state does not fire for this
                    // close, so the verdict carries nothing for it.
                    FirePlan::Skip {
                        reason: FireSkipReason::StateMismatch,
                    } => continue,
                    FirePlan::Skip { .. } | FirePlan::Record { .. } => None,
                };
                targets.push(FrozenTarget {
                    trigger_id: trigger.id,
                    workflow_name: name.to_owned(),
                    state: close.state,
                    error: close.error.clone(),
                    input_schema,
                    run,
                });
            }
        }
        Ok(targets)
    }

    /// The quota of the type `workflow_name`, as this process registers it.
    /// The decider runs the cycle, so it registers the type.
    fn frozen_run_quota(&self, workflow_name: &str) -> FrozenRunQuota {
        FrozenRunQuota {
            quota: self
                .workflow_policies
                .get(workflow_name)
                .and_then(|policy| policy.admission().quota.as_ref().map(FrozenQuota::of)),
        }
    }

    /// The frozen type of each run that `cycle` starts, for each type that
    /// this process registers. Each child of its commands counts, and so
    /// does the successor of a cross-type continue-as-new.
    ///
    /// A run whose quota key is over its cap carries the refusal. The settle
    /// of the driver then fails the start with the inline error. It never
    /// reads its own registry for that run, which can lack the type or its
    /// quota.
    ///
    /// # Errors
    ///
    /// Returns any other error of the key resolution. The decision then
    /// fails, so no run starts with a type that this process did not freeze.
    fn frozen_runs(&self, cycle: &WireCycle) -> SqliteResult<Vec<FrozenRun>> {
        let mut starts: Vec<(Option<ExecutionId>, &str, &Value)> = Vec::new();
        let commands = match &cycle.outcome {
            WireOutcome::Suspended { commands } => commands.as_slice(),
            _ => &[],
        };
        for command in commands.iter().chain(&cycle.pending) {
            if let Some((child, name, input)) = command.child_start() {
                starts.push((Some(child), name, input));
            }
        }
        if let WireOutcome::ContinuedAsNew {
            input,
            new_workflow_type: Some(target),
        } = &cycle.outcome
        {
            starts.push((None, target, input));
        }
        let mut runs = Vec::with_capacity(starts.len());
        for (child, name, input) in starts {
            // A type that this process does not register has nothing to
            // freeze. A DAG is no plain workflow type, so the driver checks
            // its own registry for it.
            let Some(policy) = self.workflow_policies.get(name) else {
                continue;
            };
            if self.workflows.contains_key(name) && !self.dags.contains_key(name) {
                runs.push(policy.freeze(child, name, input)?);
            }
        }
        Ok(runs)
    }

    /// The frozen defaults of each activity that `commands` schedule and
    /// that this process registers.
    fn frozen_defaults(
        &self,
        commands: &[WorkflowCommand],
        input: &Value,
    ) -> SqliteResult<Vec<FrozenActivity>> {
        let overrides = self.workflow_policies.run_defaults();
        let mut frozen = Vec::new();
        for cmd in commands {
            let WorkflowCommand::ScheduleActivity {
                activity_id,
                name,
                retry_policy_override,
                start_to_close_override,
                ..
            } = cmd
            else {
                continue;
            };
            if autumn_harvest::is_reserved_session_activity_name(name) {
                continue;
            }
            let Some(spec) = super::activity_spec(&self.activities, name) else {
                continue;
            };
            let call = ScheduleCall {
                activity_id: *activity_id,
                name,
                retry_policy_override: retry_policy_override.as_ref(),
                start_to_close_override: *start_to_close_override,
            };
            frozen.push(frozen_activity(
                spec,
                &call,
                overrides,
                &self.activities,
                || Ok(input.clone()),
            )?);
        }
        Ok(frozen)
    }

    /// The local activity that the batch of `commands` runs first, as the
    /// settle of the driver picks it.
    ///
    /// A batch that fails its shape check runs none: the settle fails the
    /// run. An activity that this process does not register gives the
    /// error of the task. An activity that `decision` does not admit runs
    /// no body: the settle commits its batch under the caps first, as an
    /// inline cycle does.
    fn first_local_activity(
        &self,
        decision: &RemoteDecision,
        commands: &[WorkflowCommand],
    ) -> Result<Option<worker::LocalRun>, String> {
        let Some(run) = commands.iter().find_map(local_run_of) else {
            return Ok(None);
        };
        if check_batch_shape(commands).is_err() {
            return Ok(None);
        }
        if super::activity_spec(&self.activities, &run.name).is_none() {
            return Err(format!(
                "local activity {} is not registered on this worker",
                run.name
            ));
        }
        Ok(decision.admits_local(run.activity_id).then_some(run))
    }

    /// Run the attempts of the local activity `run` of a decision, as the
    /// drive of its run would.
    ///
    /// It takes `&mut self` only so that its future stays `Send`. A shared
    /// borrow of the runtime is not `Send`, because its connection is not
    /// `Sync`.
    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "a shared borrow of the runtime makes the future not Send"
    )]
    async fn run_remote_local(
        &mut self,
        decided: DecidedRemote<'_>,
        run: worker::LocalRun,
    ) -> RecordedLocal {
        let DecidedRemote {
            decision,
            headers,
            progress,
            ..
        } = decided;
        let Some(spec) = super::activity_spec(&self.activities, &run.name) else {
            return RecordedLocal {
                activity_id: run.activity_id,
                attempts: Vec::new(),
            };
        };
        let now_fn = std::sync::Arc::clone(&self.now_fn);
        let now = move || now_fn().as_millisecond();
        let owner = worker::RunOwner {
            workflow_id: &decision.workflow_id,
            workflow_type: &decision.workflow_name,
            tenant: None,
            context_headers: headers,
            state: &self.shared_state,
            codecs: &self.payload_codecs,
            sessions: crate::session::SessionHost {
                worker_id: &self.worker_id,
                max_sessions: self.max_sessions,
            },
            quota: self
                .workflow_policies
                .get(&decision.workflow_name)
                .and_then(|policy| policy.admission().quota),
            labels: &self.worker_labels,
            breakers: &self.breakers,
            // The body stages its entries here. The settle on the driver
            // stores them with the completion.
            write_ledger: self.write_ledger.as_ref(),
            cost_hold: self.cost_hold.as_ref(),
            result_store: None,
            metrics: &self.metrics,
            activity_defaults: self.workflow_policies.run_defaults(),
            served_queues: None,
            worker_build: &self.worker_build,
            task_outcomes: self.task_outcomes.as_deref(),
            shard_label: 0,
            fairness_key: None,
            // The local body sends its live chunks here, as an inline local
            // body sends them to the sink of its runtime.
            progress: progress.cloned(),
            // This body has no connection, so it commits nothing.
            sync: crate::commit_sync::CommitSync::each_commit(),
        };
        record_local_attempt(
            decision.exec_id,
            (&owner, &decision.queue),
            spec,
            &run,
            decision.attempt_deadline(),
            &now,
        )
        .await
    }

    /// Settle the posted `verdict` as a local cycle would.
    ///
    /// The settle runs only when the decision of the verdict still waits.
    /// The run must also show the tail seq, the planned events and the
    /// cancel request that the decision read. Otherwise the verdict changes
    /// nothing, and the next drive publishes a fresh decision. Returns
    /// whether the verdict settled.
    ///
    /// The decision of a verdict whose local body ran waits until the
    /// verdict commits. A settle that fails, or a verdict of a paused run,
    /// keeps it. The caller then gives the same verdict again, and the
    /// drive publishes no fresh decision. So a local body that ran never
    /// runs again. A verdict that ran no body keeps its decision only over
    /// a storage fault. Each other error drops it, and the next drive
    /// publishes a fresh one. The plugin market keeps the
    /// row of such a verdict, see
    /// [`remote_decision_waits`](Self::remote_decision_waits).
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Fenced`] when the
    /// write fence refuses a commit of the settle.
    pub async fn apply_remote_decision(&mut self, verdict: RemoteVerdict) -> SqliteResult<bool> {
        // The settle can run activity bodies. The caller deletes the row of
        // the verdict next, so each commit is durable first.
        let applied = self.settle_verdict(verdict).await;
        self.sync_exit(applied)
    }

    /// The settle of [`apply_remote_decision`](Self::apply_remote_decision).
    async fn settle_verdict(&mut self, verdict: RemoteVerdict) -> SqliteResult<bool> {
        self.drive_slots = self.activity_slots;
        let Some(outstanding) = self.remote_decisions.take(&verdict.decision_id) else {
            return Ok(false);
        };
        // The decision names the run. A verdict field never does.
        let exec = outstanding.decision.exec_id;
        // A decider of an older revision froze none of the values that this
        // driver reads from the verdict. A decider whose build a revoked
        // compat pair no longer lets run the run decided it with the wrong
        // code. Neither verdict settles unless its local body ran. The next
        // drive publishes a fresh decision, with the builds of now. A storage
        // fault in this read keeps the decision, as a failed settle does. So
        // a local body that ran never runs again.
        let allowed = match crate::build_routing::allowed_builds_of_run(&self.conn, exec) {
            Ok(allowed) => allowed,
            Err(err) => {
                self.remote_decisions.keep(outstanding);
                return Err(err);
            }
        };
        if !verdict.settles_under(outstanding.decision.min_revision, allowed.as_deref()) {
            tracing::info!(
                execution_id = %exec,
                revision = verdict.revision,
                "harvest-sqlite drops a verdict of a decider that may not decide the run"
            );
            return Ok(false);
        }
        if let Some(budget) = verdict.cycle.cut_budget() {
            // A cut at the threshold fails the run. Its triggers read the
            // frozen policy of each target type, as a settle does.
            let mut cycle = verdict.cycle;
            let types = cycle.take_target_types();
            self.remote_decisions.remember_types(exec, &types);
            self.remote_decisions.frozen = Some(typed_only(&outstanding.decision, types));
            let mut counted = outstanding.cut_counted;
            let cut = self.settle_remote_cut(&outstanding.decision, budget, &mut counted);
            self.remote_decisions.frozen = None;
            // A cut under the threshold returns `WorkflowTaskTimedOut`. Any
            // other error sealed nothing, so the same verdict comes again.
            // The retry keeps the strike that this try counted.
            if matches!(&cut, Err(error) if !matches!(error, SqliteError::WorkflowTaskTimedOut { .. }))
            {
                self.remote_decisions.keep(Outstanding {
                    cut_counted: counted,
                    ..outstanding
                });
            }
            return cut;
        }
        // The body ended within its budget, so its run has no strike.
        self.clear_task_timeout_strikes(exec);
        let now_fn = self.now_fn.clone();
        let failure_now = move || now_fn().as_millisecond();
        let mut cycle = remote_wire::open_cycle(&self.payload_codecs, verdict.cycle);
        if let Some(error) = cycle.unsealed_error() {
            let error = error.to_owned();
            // The failure of the run fires its triggers. They read the
            // frozen policy of each target type, as a settle does.
            let types = cycle.take_target_types();
            self.remote_decisions.remember_types(exec, &types);
            self.remote_decisions.frozen = Some(typed_only(&outstanding.decision, types));
            let settled = self.settle_remote_unsealed(outstanding, &error, &failure_now);
            self.remote_decisions.frozen = None;
            return settled;
        }
        let decision = &outstanding.decision;
        let run = (decision.workflow_name.clone(), decision.queue.clone());
        let began = std::time::Instant::now();
        // A settle dropped mid-way can leave its watch. That settle
        // committed nothing, so this settle starts with no watch.
        self.cycle_watch = None;
        // The frozen runs and targets hold for each seal of the settle. That
        // is the deadline gate, the cycle, the attempts of a stored batch and
        // the seal after an error. Each seal then finds the target that the
        // decider froze for its close.
        let held = decision
            .triggers
            .iter()
            .map(|trigger| (trigger.id, trigger.target_workflow_name.clone()));
        let types = cycle.take_target_types();
        self.remote_decisions.remember_types(exec, &types);
        let frozen =
            crate::frozen::FrozenRuns::of(exec, (cycle.take_runs(), cycle.take_targets()), held)
                .with_types(types);
        self.remote_decisions.frozen = Some(frozen);
        let result = boxed(|| self.settle_remote(outstanding, cycle, &failure_now)).await;
        let applied = matches!(result, Ok(Some(_)));
        let result = result.map(|state| state.unwrap_or(RunState::WaitingDelivery));
        // A verdict that ends its run records the metrics of an inline end.
        self.record_settle_end(exec, (&run.0, &run.1), began.elapsed(), &result);
        // The settle commits now, so a failure seal reads the clock now.
        let result = self.seal_after_error(exec, result, failure_now(), &failure_now);
        self.remote_decisions.frozen = None;
        // The settle records what it delivered, as an inline cycle does.
        self.record_cycle_watch(&result, failure_now());
        result?;
        self.forget_sealed_strikes()?;
        Ok(applied)
    }

    /// Whether the verdict of a run in `state` on `queue` waits for a
    /// resume: a pause of the run or a hold of its queue.
    ///
    /// A hold of the queue holds the decision cycles of the run. So it holds
    /// the verdict of a body that ran, as a pause of the run does.
    fn holds_verdict(&self, state: &str, queue: &str) -> SqliteResult<bool> {
        Ok(state == crate::pause::PAUSED_STATE
            || (state == "RUNNING" && crate::dispatch_pause::queue_held(&self.conn, queue)?))
    }

    /// Fail the run of a verdict whose local body ran and whose cycle did
    /// not seal or open, see [`WireCycle::unsealed`]. Returns whether the
    /// verdict settled.
    ///
    /// An inline attempt whose result does not encode fails its run in the
    /// same way, as on Postgres. So no later decision runs the body again.
    /// A paused run or a run on a held queue keeps the decision until its
    /// resume. A failed seal keeps it too, so the same verdict comes again.
    fn settle_remote_unsealed(
        &mut self,
        outstanding: Outstanding,
        error: &str,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<bool> {
        let exec = outstanding.decision.exec_id;
        let run = (
            outstanding.decision.workflow_name.clone(),
            outstanding.decision.queue.clone(),
        );
        let state = match store::execution_state(&self.conn, exec) {
            Ok(state) => state,
            Err(read) => {
                self.remote_decisions.keep(outstanding);
                return Err(read);
            }
        };
        let held = match self.holds_verdict(&state, &outstanding.decision.queue) {
            Ok(held) => held,
            Err(read) => {
                self.remote_decisions.keep(outstanding);
                return Err(read);
            }
        };
        if held {
            self.remote_decisions.keep(Outstanding {
                held: true,
                ..outstanding
            });
            return Ok(false);
        }
        if state != "RUNNING" {
            return Ok(false);
        }
        let began = std::time::Instant::now();
        let now = failure_now();
        let result = self.fail_for_unsealed_local(exec, error, now, failure_now());
        if result.is_err() {
            self.remote_decisions.keep(outstanding);
        } else {
            self.remote_decisions.admitted.remove(&exec);
            self.history_cache.forget(exec);
        }
        self.record_settle_end(exec, (&run.0, &run.1), began.elapsed(), &result);
        result?;
        self.forget_sealed_strikes()?;
        Ok(true)
    }

    /// The settle of [`apply_remote_decision`](Self::apply_remote_decision).
    /// `None` when the verdict read a stale tail, or when it waits for the
    /// resume of its run.
    ///
    /// The decision of a verdict that waits goes back to the waiting
    /// decisions. So does the decision of a failed settle of a verdict
    /// whose body ran, or of a settle that a storage fault stopped. A
    /// failure after the batch committed marks it, so the next try appends
    /// only the attempts.
    async fn settle_remote(
        &mut self,
        mut outstanding: Outstanding,
        cycle: WireCycle,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<Option<RunState>> {
        let exec = outstanding.decision.exec_id;
        let ran_local = cycle.ran_a_local_body();
        let mut resume = None;
        let settled =
            boxed(|| self.settle_remote_view(&outstanding, cycle, failure_now, &mut resume)).await;
        match settled {
            Ok(Settled::Done(state)) => Ok(Some(state)),
            Ok(Settled::Stale) => Ok(None),
            Ok(Settled::Held) => {
                outstanding.held = true;
                self.remote_decisions.keep(outstanding);
                Ok(None)
            }
            // A verdict whose body ran keeps its decision, so the body
            // never runs again. A batch that committed before the error
            // stays, so the retry must not apply it again. A storage fault
            // ends, so the same verdict settles once it does.
            Err(error) if ran_local || is_storage_fault(&error) => {
                if ran_local && outstanding.resume.is_none() {
                    outstanding.resume = self.committed_resume(exec, resume);
                }
                self.remote_decisions.keep(outstanding);
                Err(error)
            }
            // Any other error of a verdict that ran no body repeats for the
            // same verdict. So the verdict loses its decision, and the next
            // drive publishes a fresh one, as a failed Postgres workflow
            // task is decided again. A newer decider can then decide it.
            Err(error) => Err(error),
        }
    }

    /// The resume of a failed settle whose batch committed. `None` when
    /// nothing of the settle is stored.
    ///
    /// The driver writes the file alone, so a stored tail past the base of
    /// the settle is the batch of the settle.
    fn committed_resume(&self, exec: ExecutionId, resume: Option<Resume>) -> Option<Resume> {
        let resume = resume?;
        let next_seq = store::next_seq(&self.conn, exec).ok()?;
        (next_seq > resume.base.next_seq).then_some(resume)
    }

    /// Watch the settle of the new batch `ingest` of `exec`, over the
    /// stored history `loaded` of the run `row`. The settle records what it
    /// commits once it ends, as an inline cycle does. A settle of a stored
    /// batch watches nothing, because the first try of that batch watched it.
    fn watch_settle(
        &mut self,
        exec: ExecutionId,
        row: &store::CycleRow,
        loaded: &crate::history_cache::LoadedHistory,
        ingest: &worker::SignalIngest,
    ) {
        let labels = (row.workflow_name.as_str(), row.config.queue());
        let from_seq = loaded.mark().next_seq;
        self.watch_cycle(super::engine_metrics::CycleWatch::new(
            exec,
            labels,
            from_seq,
            &loaded.events,
        ));
        self.watch_signals(ingest.has_signals());
    }

    /// Settle `cycle` against the read of `outstanding`.
    ///
    /// The planned events compare at the clock of the decision. Each write
    /// of the settle reads the clock of the settle, as a Postgres commit
    /// anchors at `NOW()`. So a timer that a decision arms after a wait in
    /// the market still runs its full duration.
    ///
    /// A suspended verdict that appends nothing parks the run on its key.
    /// The next drive then publishes no decision until the key changes, or
    /// until a wait of the run can end with no new event. A settle that
    /// rolls back parks nothing, because the run tries it again.
    ///
    /// A verdict with local attempts reports a body that ran. It settles
    /// also after staged input, a pause or an event of another writer, see
    /// [`moved_view`](Self::moved_view). A verdict of a paused run, or of a
    /// run on a held queue, waits for the resume. `resume` gets what the
    /// settle read before its batch.
    async fn settle_remote_view(
        &mut self,
        outstanding: &Outstanding,
        mut cycle: WireCycle,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        resume: &mut Option<Resume>,
    ) -> SqliteResult<Settled> {
        let Outstanding { decision, key, .. } = outstanding;
        let exec = decision.exec_id;
        let ran_local = cycle.ran_a_local_body();
        let row = store::cycle_row(&self.conn, exec)?;
        if ran_local && self.holds_verdict(&row.state, row.config.queue())? {
            return Ok(Settled::Held);
        }
        // A verdict whose body ran settles also when this driver now serves
        // the queue of the run. Its next cycle would run the body again.
        if row.state != "RUNNING" || (!ran_local && !self.decides_elsewhere(&row.config)?) {
            return Ok(Settled::Stale);
        }
        if let Some(rest) = &outstanding.resume {
            let (settled, next) = self.settle_remote_rest(exec, &row, rest, cycle, failure_now)?;
            self.admit_next(exec, next, rest, !outstanding.held);
            return Ok(settled);
        }
        // The body of an admitted local activity ran. Its batch is stored,
        // so the settle appends the attempts only, as an inline drive does
        // after the commit of the batch.
        if let Some(read) = self.admitted_read(decision, &cycle, &row)? {
            let (settled, next) = self.settle_remote_rest(exec, &row, &read, cycle, failure_now)?;
            self.remote_decisions.admitted.remove(&exec);
            self.admit_next(exec, next, &read, !outstanding.held);
            return Ok(settled);
        }
        if self.open_cycle_gate(exec, failure_now(), &row)?.is_some() {
            return Ok(Settled::Stale);
        }
        let mut loaded = self.history_cache.load(&self.conn, exec)?;
        loaded.residence = None;
        let base = loaded.mark();
        let read = ReadView {
            decision,
            key,
            tail_seq: base.next_seq.saturating_sub(1),
            events: &loaded.events,
            cancel: row.cancel.as_ref(),
        };
        let Some((ingest, cancel)) = self.settle_view(&read, base, ran_local)? else {
            self.history_cache.keep(exec, loaded);
            return Ok(Settled::Stale);
        };
        self.watch_settle(exec, &row, &loaded, &ingest);
        let cancel_reason = cancel.as_ref().map(|(reason, _)| reason.clone());
        let store::CycleRow {
            config,
            workflow_name,
            workflow_id,
            context_headers,
            ..
        } = row;
        let budget_end = cancel
            .as_ref()
            .map(|(_, from)| from.saturating_add(CANCEL_CLEANUP_EVENT_BUDGET));
        *resume = Some(Resume {
            base,
            ingested: ingest.len(),
            budget_end,
            cancel_reason: cancel_reason.clone(),
        });
        loaded.events.extend(ingest.events().cloned());
        let seen = loaded.events.len();
        let suspended = matches!(cycle.outcome, WireOutcome::Suspended { .. });
        let (frozen, local) = cycle.take_recorded();
        let run_quota = cycle.run_quota;
        let (outcome, pending) = cycle.into_core();
        let lent = LentCycle {
            outcome,
            pending,
            span: tracing::Span::none(),
            router: None,
            history: Some(std::mem::take(&mut loaded.events)),
            residency: Residency::Unknown,
        };
        let decided = Decided {
            config,
            workflow_name,
            workflow_id,
            context_headers: context_headers.unwrap_or_default(),
            cancel_reason,
            budget_end,
            base,
            ingest,
            seen,
            recorded: Some(Recorded::of(frozen, local, run_quota)),
        };
        let now = failure_now();
        self.remote_decisions.admitting = None;
        // The market deletes the verdict after this settle. So the settle
        // runs the whole cycle, and its decision is synced.
        self.open_drain = None;
        self.cycle_mode = super::drains::CycleMode::Whole;
        let result =
            boxed(|| self.settle_cycle(exec, now, failure_now, &mut loaded, decided, lent)).await;
        let result = boxed(|| self.drain_whole_cycle(result, failure_now)).await;
        let admitting = self.remote_decisions.admitting.take();
        // A rolled-back settle, such as a child over its quota, waits for
        // its backoff and then runs again. So it parks no key.
        let committed = result.is_ok();
        let state = self.close_open_cycle(exec, now, result, loaded)?;
        if committed {
            self.after_settle(outstanding, admitting, suspended, resume.as_ref())?;
        }
        Ok(Settled::Done(state))
    }

    /// The ingest and the cancel that a settle of `read` applies, or `None`
    /// for a stale verdict. The same clock gives the same plan, so a match
    /// means that no signal, timer or cancel arrived since the decision.
    /// A verdict whose body ran settles also over a moved view, see
    /// [`moved_view`](Self::moved_view).
    fn settle_view(
        &self,
        read: &ReadView<'_>,
        base: store::StoredMark,
        ran_local: bool,
    ) -> SqliteResult<Option<SettleView>> {
        let exec = read.decision.exec_id;
        let count = read.events.len();
        let ingest = self.plan_ingest(exec, read.decision.now, count, base.bytes)?;
        let cancel_reason = read.cancel.map(|(reason, _)| reason.as_str());
        if DecisionKey::of(base, &ingest, cancel_reason)? == *read.key {
            return Ok(Some((ingest, read.cancel.cloned())));
        }
        if ran_local {
            return Self::moved_view(read, ingest);
        }
        Ok(None)
    }

    /// Admit the body of a committed batch, or park the run of a committed
    /// suspended verdict that appended nothing. `admitting` is the local
    /// activity that the batch scheduled with no body. `read` is what the
    /// settle read before its batch.
    fn after_settle(
        &mut self,
        outstanding: &Outstanding,
        admitting: Option<ActivityExecId>,
        suspended: bool,
        read: Option<&Resume>,
    ) -> SqliteResult<()> {
        let Outstanding {
            decision,
            key,
            held,
            ..
        } = outstanding;
        let exec = decision.exec_id;
        if store::execution_state(&self.conn, exec)? != "RUNNING" {
            return Ok(());
        }
        // The batch committed the schedule of a local activity, and no body
        // ran. The next decision runs the body, so the run never parks.
        if let Some(activity_id) = admitting
            && let Some(read) = read.cloned()
        {
            self.remote_decisions.admitted.insert(
                exec,
                Admission {
                    activity_id,
                    read,
                    slot: !held,
                },
            );
        } else if suspended && store::next_seq(&self.conn, exec)? == key.tail_seq.saturating_add(1)
        {
            self.remote_decisions.parked.insert(exec, key.clone());
        }
        Ok(())
    }

    /// Append the local attempts of a verdict whose batch is stored, after a
    /// failed first try. `resume` holds what the first try read.
    ///
    /// The attempts that history records are skipped, so each attempt lands
    /// once. The caps are those of the first try. An activity that history
    /// shows as ended needs no attempt. The next drive then replays the run.
    ///
    /// Also returns the local activity whose next attempt runs at once, see
    /// [`admit_next`](Self::admit_next).
    fn settle_remote_rest(
        &mut self,
        exec: ExecutionId,
        row: &store::CycleRow,
        resume: &Resume,
        mut cycle: WireCycle,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<(Settled, Option<ActivityExecId>)> {
        let (_, local) = cycle.take_recorded();
        let (outcome, _) = cycle.into_core();
        let WorkflowOutcome::Suspended { commands } = &outcome else {
            return Ok((Settled::Stale, None));
        };
        let Some(mut run) = commands.iter().find_map(local_run_of) else {
            return Ok((Settled::Stale, None));
        };
        // The stored history changes below, so the cache entry goes.
        self.history_cache.forget(exec);
        let events = store::load_history(&self.conn, exec)?;
        let Some(stored) = local_progress(&events, run.activity_id) else {
            return Ok((Settled::Done(RunState::InProgress), None));
        };
        run.failed_attempts = run.failed_attempts.max(stored);
        let caps = self.attempt_caps(resume, &row.workflow_name);
        let now = failure_now();
        let end = self.append_recorded_local(
            exec,
            &run,
            local.as_ref(),
            &caps,
            now,
            failure_now,
            resume.cancel_reason.as_deref(),
        )?;
        Ok(match end {
            AttemptEnd::Closed(state) => (Settled::Done(state), None),
            AttemptEnd::Done => (Settled::Done(RunState::InProgress), None),
            AttemptEnd::Next => (Settled::Done(RunState::InProgress), Some(run.activity_id)),
        })
    }

    /// Admit the next attempt of the local activity `next` of `exec`, under
    /// the caps of `read`.
    ///
    /// An inline drive runs that attempt at once, under the same caps. The
    /// market runs it in the next decision. Another writer can append to
    /// the history while the body of an attempt runs. The settle of that
    /// attempt counts those events, so no body runs after an attempt whose
    /// commit reaches a cap.
    ///
    /// `slot` is false after a verdict that waited for the resume of its
    /// run. The pause gave the slot back, so the attempt waits for the gate.
    fn admit_next(
        &mut self,
        exec: ExecutionId,
        next: Option<ActivityExecId>,
        read: &Resume,
        slot: bool,
    ) {
        if let Some(activity_id) = next {
            self.remote_decisions.admitted.insert(
                exec,
                Admission {
                    activity_id,
                    read: read.clone(),
                    slot,
                },
            );
        }
    }

    /// What the settle of the batch of the admitted local activity read,
    /// when `cycle` ran the body of that activity. `None` when `decision`
    /// admitted no body that `cycle` ran.
    ///
    /// A restarted driver holds no admission. The settle then reads the
    /// caps of the stored history, as an inline cycle after a restart does.
    fn admitted_read(
        &self,
        decision: &RemoteDecision,
        cycle: &WireCycle,
        row: &store::CycleRow,
    ) -> SqliteResult<Option<Resume>> {
        let Some(admitted) = decision.admitted_local else {
            return Ok(None);
        };
        let ran = cycle.ran_a_local_body()
            && cycle
                .local
                .as_ref()
                .is_some_and(|local| local.activity_id == admitted.activity_id);
        if !ran {
            return Ok(None);
        }
        let exec = decision.exec_id;
        if let Some(admission) = self.remote_decisions.admitted.get(&exec)
            && admission.activity_id == admitted.activity_id
        {
            return Ok(Some(admission.read.clone()));
        }
        let cancel = row.cancel.as_ref();
        Ok(Some(Resume {
            base: store::stored_mark(&self.conn, exec)?,
            ingested: 0,
            budget_end: cancel.map(|(_, from)| from.saturating_add(CANCEL_CLEANUP_EVENT_BUDGET)),
            cancel_reason: cancel.map(|(reason, _)| reason.clone()),
        }))
    }

    /// The plan and the cancel of the settle of a verdict whose body ran,
    /// on a run that moved since its decision. `None` when the verdict is
    /// stale.
    ///
    /// Input that waits for a cycle does not move the tail: new signals, a
    /// due timer or a cancel request. The settle appends the planned events
    /// that the decision read, and the rest waits for the next decision.
    /// The cancel counts only when the decision read it.
    ///
    /// The stored tail may also hold events that another writer appended,
    /// see [`is_foreign_append`]. The settle then appends the verdict after
    /// them, so the attempts of the body are kept. A tail with any other
    /// event, such as a command event of another cycle, is stale.
    fn moved_view(
        read: &ReadView<'_>,
        mut ingest: worker::SignalIngest,
    ) -> SqliteResult<Option<SettleView>> {
        let ReadView {
            decision,
            key,
            tail_seq,
            events,
            cancel,
        } = *read;
        let Some(since) = events.get(decision.history.len()..) else {
            return Ok(None);
        };
        let moved = i64::try_from(since.len()).unwrap_or(i64::MAX);
        if tail_seq.saturating_sub(moved) != key.tail_seq || !since.iter().all(is_foreign_append) {
            return Ok(None);
        }
        // Signals plan in arrival order, so the events that the decision
        // read are the head of the plan of now.
        if ingest.len() < decision.ingest.len() {
            return Ok(None);
        }
        ingest.truncate(decision.ingest.len())?;
        let planned: Vec<&WorkflowEvent> = ingest.events().collect();
        if serde_json::to_string(&planned)? != key.ingest {
            return Ok(None);
        }
        let cancel = match (&key.cancel, cancel) {
            (None, _) => None,
            (Some(seen), Some(now)) if *seen == now.0 => Some(now.clone()),
            (Some(_), _) => return Ok(None),
        };
        Ok(Some((ingest, cancel)))
    }

    /// Whether the decision `decision_id` still waits for its verdict.
    ///
    /// A verdict that did not settle keeps its decision: its settle failed,
    /// or its run is paused. The market then keeps the row of the verdict
    /// and gives it again on its next pass. It deletes the row only once
    /// the decision no longer waits.
    #[must_use]
    pub fn remote_decision_waits(&self, decision_id: &str) -> bool {
        self.remote_decisions.waiting(decision_id).is_some()
    }

    /// Wait again for the verdict of the published `decision`, which this
    /// driver does not hold. Returns `false` when it cannot be adopted.
    ///
    /// The market keeps the row of a claimed or posted decision across a
    /// restart of the driver. The claimant can have run a local activity,
    /// so a fresh decision would run that body again. The new driver adopts
    /// the decision of the row instead, and its verdict then settles.
    ///
    /// - The run must be live.
    /// - A run with no waiting decision adopts it.
    /// - A run whose waiting decision is `unpublished` adopts it in place
    ///   of that one. The market then publishes no row for `unpublished`.
    ///   The tail of the run can have moved since the publish, by foreign
    ///   appends only, see [`is_foreign_append`]. A due timer that the
    ///   restarted driver fired is such an append.
    /// - Any other waiting decision stays, and the row goes. So does a
    ///   decision whose tail moved by an event of a cycle, such as the
    ///   settle of its own verdict.
    ///
    /// An adopted verdict over a moved tail settles as any such verdict
    /// does. A verdict that ran a body keeps its attempts, and a verdict
    /// that ran no body is stale.
    ///
    /// The adopted decision holds a slot of the concurrency key of its run.
    /// The market adopts with
    /// [`adopt_remote_decision_with_slot`](Self::adopt_remote_decision_with_slot),
    /// which reads the claim state of the row.
    ///
    /// # Errors
    ///
    /// Returns a persistence error. A decision whose planned events do not
    /// open with the codecs of the runtime is not adopted.
    pub fn adopt_remote_decision(
        &mut self,
        decision: RemoteDecision,
        unpublished: Option<&str>,
    ) -> SqliteResult<bool> {
        self.adopt_remote_decision_with_slot(decision, unpublished, true)
    }

    /// Adopt `decision`, as [`adopt_remote_decision`](Self::adopt_remote_decision)
    /// does. `holds_slot` says whether it holds a slot of the concurrency key
    /// of its run.
    ///
    /// A decision whose claim the last driver admitted holds it. So does a
    /// decision with a posted verdict. A pending decision and a claim that
    /// waits for its admission hold none. The new driver then admits such
    /// a claim only while the key has a free slot. A decision with no slot
    /// admission holds its slot whatever `holds_slot` says. Its claim
    /// decides with no admission.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, as `adopt_remote_decision` does.
    pub fn adopt_remote_decision_with_slot(
        &mut self,
        decision: RemoteDecision,
        unpublished: Option<&str>,
        holds_slot: bool,
    ) -> SqliteResult<bool> {
        let exec = decision.exec_id;
        let live = match store::execution_state(&self.conn, exec) {
            Ok(state) => crate::pause::is_live(&state),
            Err(crate::SqliteError::ExecutionNotFound(_)) => false,
            Err(error) => return Err(error),
        };
        if !live {
            return Ok(false);
        }
        if let Some(waiting) = self.remote_decisions.outstanding.get(&exec) {
            let held = &waiting.decision;
            if held.decision_id == decision.decision_id {
                return Ok(true);
            }
            if unpublished != Some(held.decision_id.as_str()) {
                return Ok(false);
            }
            if held.tail_seq != decision.tail_seq && !self.moved_by_foreign_appends(&decision)? {
                return Ok(false);
            }
        }
        let key = match remote_wire::open_decision(&self.payload_codecs, &decision) {
            Ok(opened) => DecisionKey {
                tail_seq: decision.tail_seq,
                ingest: serde_json::to_string(&opened.ingest)?,
                cancel: decision.cancel_reason.clone(),
            },
            Err(error) => {
                tracing::warn!(
                    decision = %decision.decision_id,
                    error_kind = autumn_harvest::codec_rotation::sweep_error_kind(&error),
                    "harvest-sqlite cannot open a decision to adopt"
                );
                return Ok(false);
            }
        };
        let decisions = &mut self.remote_decisions;
        decisions.outbox.retain(|queued| queued.exec_id != exec);
        decisions.parked.remove(&exec);
        decisions.keep(Outstanding {
            decision,
            key,
            beat: None,
            resume: None,
            held: false,
            slot: holds_slot,
            cut_counted: false,
        });
        Ok(true)
    }

    /// Whether only foreign appends moved the tail of the run of `decision`
    /// since the decision read it, see [`is_foreign_append`].
    fn moved_by_foreign_appends(&mut self, decision: &RemoteDecision) -> SqliteResult<bool> {
        let exec = decision.exec_id;
        let loaded = self.history_cache.load(&self.conn, exec)?;
        let tail_seq = loaded.mark().next_seq.saturating_sub(1);
        let foreign = loaded
            .events
            .get(decision.history.len()..)
            .is_some_and(|since| {
                let moved = i64::try_from(since.len()).unwrap_or(i64::MAX);
                tail_seq.saturating_sub(moved) == decision.tail_seq
                    && since.iter().all(is_foreign_append)
            });
        self.history_cache.keep(exec, loaded);
        Ok(foreign)
    }

    /// Publish the decision of `key` again, after the sweep returned the
    /// claim of a dead claimant. Returns `false` when it no longer waits.
    ///
    /// The driver can decide the run itself now, after a change of its
    /// served queues or of the build compat pairs. The decision then goes,
    /// and the next pass decides the run again from the config of now. A
    /// read error keeps the decision, so it publishes again.
    pub fn return_remote_decision(&mut self, key: &RemoteKey) -> bool {
        if let Err(error) = self.forget_closed_decisions() {
            tracing::warn!(%error, "harvest-sqlite cannot read the runs of its decisions");
        }
        let Some(exec) = self
            .remote_decisions
            .waiting(&key.task_id)
            .map(|outstanding| outstanding.decision.exec_id)
        else {
            return false;
        };
        let elsewhere =
            store::run_config(&self.conn, exec).and_then(|config| self.decides_elsewhere(&config));
        match elsewhere {
            Ok(true) => {}
            Ok(false) => {
                self.remote_decisions.drop_waiting(exec);
                return false;
            }
            Err(error) => {
                tracing::warn!(%error, %exec, "harvest-sqlite cannot read the run of a returned decision");
            }
        }
        let Some(outstanding) = self.remote_decisions.waiting_mut(&key.task_id) else {
            return false;
        };
        // The next claim of the decision starts its own window. The decision
        // holds no slot until the driver admits that claim, as a Postgres
        // task back to `PENDING` no longer counts toward its key.
        outstanding.beat = None;
        outstanding.slot = false;
        let decision = outstanding.decision.clone();
        self.remote_decisions.outbox.push(decision);
        true
    }

    /// Admit the claim of the decision of `key`: check the hold of its
    /// queue, then take a slot of the concurrency key of its run.
    ///
    /// A Postgres claim takes no workflow task of a held queue. It counts
    /// the claimed workflow tasks of its key, so a pending task holds no
    /// slot. The claim of a decision that
    /// [needs an admission](RemoteDecision::needs_admission) waits for this
    /// answer, and its claimant decides only after `Admitted`.
    ///
    /// - A decision that needs no admission is admitted at once. Its claim
    ///   decides with no wait, as the claim of an older driver does.
    /// - A hold of the queue of a keyed run drops the decision, and the
    ///   answer is `Gone`. No decider ran it. The next drive after the
    ///   release publishes again.
    /// - A hold of the queue of a claim that waits for a body admission
    ///   only answers `Held`. The driver keeps the decision, because a
    ///   decider of an older build reads no body admission and can run the
    ///   body. The market sync withdraws the row once the claim goes back
    ///   to `PENDING`. An admitted body keeps its admission in the next
    ///   publish.
    /// - A decision with no concurrency key needs no slot.
    /// - A decision that holds a slot keeps it.
    /// - Another decision takes a slot while its key has a free one. The
    ///   slots of the other runs count, as they count for an inline cycle.
    /// - At a full key, the driver drops the decision. No decider ran it.
    ///   The run publishes a fresh decision on a later pass, once a slot
    ///   frees.
    ///
    /// The driver admits each claim on its own thread, between its cycles.
    /// So an inline cycle and an admission never overlap, and the limit
    /// holds.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn admit_remote_decision(&mut self, key: &RemoteKey) -> SqliteResult<DecisionAdmit> {
        let Some(waiting) = self.remote_decisions.waiting(&key.task_id) else {
            return Ok(DecisionAdmit::Gone);
        };
        let exec = waiting.decision.exec_id;
        let holds = waiting.slot;
        let waits = waiting.decision.needs_admission();
        let gated = waiting.decision.slot_admission;
        let workflow_name = waiting.decision.workflow_name.clone();
        let queue = waiting.decision.queue.clone();
        let live = match store::execution_state(&self.conn, exec) {
            Ok(state) => crate::pause::is_live(&state),
            Err(crate::SqliteError::ExecutionNotFound(_)) => false,
            Err(error) => return Err(error),
        };
        if !live {
            self.remote_decisions.forget(exec);
            return Ok(DecisionAdmit::Gone);
        }
        // A claim that needs no admission decides at once, as a claim of an
        // older driver does. Its decider can run now. Only a claim that
        // waits for this answer ran nothing, so only such a claim of a held
        // queue goes. The run publishes again after the release.
        if !waits {
            return Ok(DecisionAdmit::Admitted);
        }
        // A decider of an older build waits for a slot admission, but it
        // reads no body admission. So only a keyed claim surely ran
        // nothing, and only its decision goes. The claim of a body keeps
        // its decision: an older decider may run that body now.
        if crate::dispatch_pause::queue_held(&self.conn, &queue)? {
            if !gated {
                return Ok(DecisionAdmit::Held);
            }
            self.remote_decisions.drop_waiting(exec);
            return Ok(DecisionAdmit::Gone);
        }
        // A decision with no concurrency key needs no slot. One of an older
        // driver never asks for an admission, and it holds its slot until it
        // settles.
        if !gated {
            return Ok(DecisionAdmit::Admitted);
        }
        if !holds && self.workflow_slot_taken(exec, &workflow_name)? {
            self.remote_decisions.drop_waiting(exec);
            return Ok(DecisionAdmit::Full);
        }
        if let Some(waiting) = self.remote_decisions.waiting_mut(&key.task_id) {
            waiting.slot = true;
        }
        Ok(DecisionAdmit::Admitted)
    }

    /// Hold each run with a concurrency key until the first market sync
    /// ends, see [`decision_market_synced`](Self::decision_market_synced).
    /// Hold each inline cycle of a run with an open local activity too.
    ///
    /// A restarted driver holds no decision. A decider can still decide a
    /// decision of its last open, and the market keeps that claim. The
    /// first sync adopts it. Until then the driver knows no slot that the
    /// claim holds, and no fence of its run. So it publishes no decision of
    /// a keyed run. The driver can serve the queue of the run now. An inline
    /// cycle could then run the admitted body of the claim again. Only a
    /// run with an open local activity can carry such a body, so only that
    /// run runs no inline cycle. Each other run runs at once, also while
    /// the market cannot be reached. A Postgres claim reads the claimed rows
    /// of the key and takes only a `PENDING` row, so it never needs this
    /// wait.
    pub const fn expect_decision_adoption(&mut self) {
        self.remote_decisions.adopting = true;
    }

    /// Whether the driver waits for the first adoption of
    /// [`expect_decision_adoption`](Self::expect_decision_adoption).
    #[must_use]
    pub const fn awaits_decision_adoption(&self) -> bool {
        self.remote_decisions.adopting
    }

    /// Record a market sync of the file. Its adoption ended, and the rows
    /// of `pending` wait for a claim.
    ///
    /// Each decision of `pending` gives back its slot. A Postgres task in
    /// `PENDING` does not count toward its key. A decider that cannot claim
    /// it then blocks no other run of the key. A claim of it takes a slot
    /// again through [`admit_remote_decision`](Self::admit_remote_decision).
    /// A decision with no slot admission keeps its slot. Its claim decides
    /// with no admission.
    ///
    /// Returns `true` when a run can move now: the sync ended the wait of
    /// [`expect_decision_adoption`](Self::expect_decision_adoption), or a
    /// decision gave back its slot.
    pub fn decision_market_synced(&mut self, pending: &[RemoteKey]) -> bool {
        let decisions = &mut self.remote_decisions;
        let mut moved = std::mem::take(&mut decisions.adopting);
        if pending.is_empty() {
            return moved;
        }
        let pending: std::collections::HashSet<&str> =
            pending.iter().map(|key| key.task_id.as_str()).collect();
        for outstanding in decisions.outstanding.values_mut() {
            let unclaimed = pending.contains(outstanding.decision.decision_id.as_str());
            let gated = outstanding.decision.slot_admission;
            if unclaimed && gated && outstanding.slot && !outstanding.held {
                outstanding.slot = false;
                moved = true;
            }
        }
        moved
    }

    /// Fail the run of the decision of `key` as a poison pill, with its
    /// dead letter. The Postgres reclaimer fails the run of a quarantined
    /// workflow task the same way. Returns `false` when it no longer waits.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn quarantine_remote_decision(
        &mut self,
        key: &RemoteKey,
        error: &str,
    ) -> SqliteResult<bool> {
        let Some(outstanding) = self.remote_decisions.take(&key.task_id) else {
            return Ok(false);
        };
        let exec = outstanding.decision.exec_id;
        if store::execution_state(&self.conn, exec)? != "RUNNING" {
            return Ok(false);
        }
        let now = (self.now_fn)().as_millisecond();
        // A failed seal keeps the decision, so the market gives the same
        // quarantine again.
        if let Err(failure) = self.fail_as_poison_pill(exec, error, now) {
            self.remote_decisions.keep(outstanding);
            return Err(failure);
        }
        self.history_cache.forget(exec);
        Ok(true)
    }
}

/// The frozen policy of each target type in `types`, for a verdict of
/// `decision` that froze no run and no target.
///
/// A cut, a stall cut and a cycle that did not seal fail their task. Each can still
/// close the run, so the triggers of that close read these policies.
pub(super) fn typed_only(
    decision: &RemoteDecision,
    types: Vec<FrozenTargetType>,
) -> crate::frozen::FrozenRuns {
    let held = decision
        .triggers
        .iter()
        .map(|trigger| (trigger.id, trigger.target_workflow_name.clone()));
    crate::frozen::FrozenRuns::of(decision.exec_id, (Vec::new(), Vec::new()), held)
        .with_types(types)
}

/// The count of the failed attempts of the local activity `activity_id`
/// that `events` record. `None` when no attempt is left to append: the
/// activity is not scheduled, or it completed or exhausted its attempts.
fn local_progress(events: &[WorkflowEvent], activity_id: ActivityExecId) -> Option<u32> {
    let mut scheduled = false;
    let mut failed = 0;
    for event in events {
        match event {
            WorkflowEvent::LocalActivityScheduled {
                activity_id: id, ..
            } if *id == activity_id => {
                scheduled = true;
            }
            WorkflowEvent::LocalActivityFailed {
                activity_id: id,
                attempt,
                ..
            } if *id == activity_id => failed = failed.max(*attempt),
            WorkflowEvent::LocalActivityCompleted {
                activity_id: id, ..
            }
            | WorkflowEvent::LocalActivityExhausted {
                activity_id: id, ..
            } if *id == activity_id => {
                return None;
            }
            _ => {}
        }
    }
    scheduled.then_some(failed)
}

/// Whether `events` show a local activity with a schedule and no result.
///
/// Only such a run can carry an admitted body in a remote decision. A
/// decider runs no other local body, see [`RemoteDecision::admits_local`].
pub(super) fn open_local_activity(events: &[WorkflowEvent]) -> bool {
    let mut open = std::collections::HashSet::new();
    for event in events {
        match event {
            WorkflowEvent::LocalActivityScheduled { activity_id, .. } => {
                open.insert(*activity_id);
            }
            WorkflowEvent::LocalActivityCompleted { activity_id, .. }
            | WorkflowEvent::LocalActivityExhausted { activity_id, .. } => {
                open.remove(activity_id);
            }
            _ => {}
        }
    }
    !open.is_empty()
}

/// Whether `error` is a fault of the storage, not of the verdict. Such a
/// fault ends, as a full disk or a lock does. Each other error repeats for
/// the same verdict.
const fn is_storage_fault(error: &SqliteError) -> bool {
    matches!(
        error,
        SqliteError::Sqlite(_) | SqliteError::DatabaseLocked { .. } | SqliteError::Io { .. }
    )
}

/// Whether a writer outside a decision cycle appends `event` to a live run.
///
/// The settle of a verdict whose local body ran may follow these events.
/// Replay finds each of them by its id, or drains it at the cursor. The
/// commands of the verdict then match as they matched on the tail that the
/// decision read. Each writer is named below:
///
/// - A pause and a resume of an operator. Replay skips them.
/// - An update and its result, which the driver admits. Replay drains them
///   and returns the stored result. It does not run the handler again.
/// - A remote activity result, an operator activity failure and an activity
///   timeout. Replay finds them by the activity id.
/// - A child result and a child timeout. Replay finds them by the child id
///   or the timer id.
/// - An external outcome that the outbox relay records. Replay drains it.
///
/// A result can land before the planned signal that won a race. The race
/// winner marker of the verdict fixes the winner, so replay keeps it.
///
/// A command event belongs to a decision cycle, so it is not in the list.
/// Each signal and each due timer of a decision is a planned event, and
/// the settle appends it. An external activity must be alone in its batch,
/// and a local activity never shares a batch with a durable await.
const fn is_foreign_append(event: &WorkflowEvent) -> bool {
    matches!(
        event,
        WorkflowEvent::WorkflowExecutionPaused { .. }
            | WorkflowEvent::WorkflowExecutionResumed { .. }
            | WorkflowEvent::UpdateAdmitted { .. }
            | WorkflowEvent::UpdateCompleted { .. }
            | WorkflowEvent::UpdateFailed { .. }
            | WorkflowEvent::ActivityStarted { .. }
            | WorkflowEvent::ActivityHeartbeat { .. }
            | WorkflowEvent::ActivityCompleted { .. }
            | WorkflowEvent::ActivityFailed { .. }
            | WorkflowEvent::ActivityTimedOut { .. }
            | WorkflowEvent::TimerFired { .. }
            | WorkflowEvent::ChildWorkflowCompleted { .. }
            | WorkflowEvent::ChildWorkflowFailed { .. }
            | WorkflowEvent::ExternalSignalDelivered { .. }
            | WorkflowEvent::ExternalSignalFailed { .. }
            | WorkflowEvent::ExternalCancelDelivered { .. }
            | WorkflowEvent::ExternalCancelFailed { .. }
            | WorkflowEvent::ExternalAwaitResolved { .. }
            | WorkflowEvent::ExternalAwaitFailed { .. }
    )
}
