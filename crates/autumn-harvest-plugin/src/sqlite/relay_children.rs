//! The relay of the children that a parent placed in another slot file.
//!
//! It mirrors the Postgres `enforce_cross_shard_children` sweep. After each
//! pass, a driver hands the due rows of its file to this relay. For each
//! row, the relay reads the child in its file, and the core
//! `next_cross_shard_child_action` decides the step from observed facts
//! only:
//!
//! - a start creates the child in its file. The open creates a missing
//!   file. A file that another process or host owns gets the start through
//!   the inbox, and its owner creates the file. The child id dedups each
//!   retry;
//! - a cancel and a parent-close cascade end the child in its file;
//! - a terminal child gives the event of its parent. The parent file
//!   records it, and drops the row, in one transaction.
//!
//! A slot that no host serves keeps the row pending. The child never falls
//! back to the parent file. A full quota of the child file defers the start,
//! and the row waits its backoff. A quota key that the child file refuses
//! fails the parent with the refusal text, and the row goes. A refusal in
//! the parent file fails the parent the same way. A child that its file does not hold after a
//! start is gone, so its parent gets a failure, as on Postgres.

use std::sync::{Arc, PoisonError};
use std::time::Instant;

use autumn_harvest::ExecutionId;
use autumn_harvest::WorkflowEvent;
use autumn_harvest::shard::CrossShardChildStatus;
use autumn_harvest::types::ParentClosePolicy;
use autumn_harvest_sqlite::cross_slot_child::{
    BORN_CANCELLED_REASON, CrossShardChildAction, CrossSlotChild,
};
use autumn_harvest_sqlite::{ChildAnswer, InboxOp, InboxOutcome, SqliteRuntime};
use autumn_web::db::fleet::FleetError;
use tokio::sync::mpsc;

use super::{Command, Ending, Located, Relay, Remote};
use crate::sqlite::HarvestSqliteError;
use crate::sqlite::slots::{ExecTarget, exec_target};

/// The most rows that one pass of a driver hands to the relay.
const CHILD_BATCH: usize = 64;

/// The state that stands for a live child in an observation. The decision
/// reads only whether a state is terminal.
const LIVE: &str = "RUNNING";

/// The state of a child that its file does not hold after its start.
const GONE: &str = "TERMINATED";

/// The error of a child that its file does not hold after its start. It
/// matches Postgres.
const GONE_ERROR: &str = "child workflow execution no longer exists on its shard \
     (collected before its terminal was delivered)";

/// What the parent file records for one row.
enum Record {
    /// The file of the child holds it now.
    Started,
    /// The file of the child ended it after a cancel.
    CancelDelivered,
    /// The row is owed nothing more.
    Retire,
    /// The parent gets the result of its awaited child.
    Deliver(WorkflowEvent),
    /// The parent-close cascade reached the detached child.
    Cascaded(ParentClosePolicy),
    /// The step failed. The row waits its backoff.
    Failed(String),
    /// The file of the child refuses its start for good with this text.
    /// The parent fails, and the row goes.
    Refused(String),
}

impl Record {
    /// Write the record of `row` in the parent file of `runtime`.
    fn apply(
        self,
        runtime: &mut SqliteRuntime,
        row: &CrossSlotChild,
    ) -> Result<(), autumn_harvest_sqlite::SqliteError> {
        let child = row.child;
        match self {
            Self::Started => runtime.cross_slot_child_started(child),
            Self::CancelDelivered => runtime.cross_slot_cancel_delivered(child),
            Self::Retire => runtime.retire_cross_slot_child(child),
            Self::Deliver(event) => runtime
                .deliver_cross_slot_child(child, row.parent, &event)
                .map(|_| ()),
            Self::Cascaded(policy) => runtime.cross_slot_cascade_applied(child, row.parent, policy),
            Self::Failed(error) => runtime.cross_slot_child_failed(child, &error),
            Self::Refused(reason) => runtime
                .cross_slot_child_refused(child, row.parent, &reason)
                .map(|_| ()),
        }
    }
}

/// The turn key of the row of `child` in the relay.
fn turn_of(child: ExecutionId) -> String {
    format!("child:{child}")
}

/// The id of the inbox row of the op `verb` on `child`. Each op of a child
/// has one row, so a retry reads the outcome of the first post.
fn inbox_id_of(child: ExecutionId, verb: &str) -> String {
    format!("{}@{verb}", turn_of(child))
}

impl Relay {
    /// Hand the due rows of the children in other slot files of the file
    /// of `runtime` to the relay.
    ///
    /// `own` reaches the driver of that file. Each row goes to its own
    /// task, so a slow target never holds back the driver.
    pub(crate) fn children(
        self: &Arc<Self>,
        runtime: &SqliteRuntime,
        own: &mpsc::WeakSender<Command>,
    ) {
        let rows = match runtime.next_cross_slot_children(CHILD_BATCH) {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite cannot read its cross-slot children");
                return;
            }
        };
        let now = Instant::now();
        for row in rows {
            let id = turn_of(row.child);
            if !self.begin(&id, now) {
                continue;
            }
            let relay = Arc::clone(self);
            let own = own.clone();
            tokio::spawn(async move {
                let ending = relay.child(row, &own).await;
                relay.end(&id, ending, &own);
            });
        }
    }

    /// Run the next step of `row`, and record its result in the parent
    /// file. Returns how the step ended.
    async fn child(&self, row: CrossSlotChild, own: &mpsc::WeakSender<Command>) -> Ending {
        let record = self.child_step(&row).await;
        let inboxed = self
            .waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&turn_of(row.child));
        let Some(record) = record else {
            return if inboxed {
                Ending::Inboxed
            } else {
                Ending::Pending
            };
        };
        let failed = matches!(record, Record::Failed(_));
        let Some(sender) = own.upgrade() else {
            return Ending::Pending;
        };
        let (reply, answer) = tokio::sync::oneshot::channel();
        let job = Box::new(move |runtime: &mut SqliteRuntime| {
            let recorded = record.apply(runtime, &row).inspect_err(|error| {
                tracing::warn!(%error, "harvest-sqlite cannot record a cross-slot child step");
            });
            let _ = reply.send(recorded.is_ok());
        });
        if sender.send(Command::Run(job)).await.is_err() {
            return Ending::Pending;
        }
        drop(sender);
        // A recorded step changed the row. The next pass takes the next
        // step at once. A failure waits its backoff.
        if answer.await.unwrap_or(false) && !failed {
            Ending::Resolved
        } else {
            Ending::Pending
        }
    }

    /// The record of the next step of `row`. `None` keeps the row as it is
    /// until a later pass.
    async fn child_step(&self, row: &CrossSlotChild) -> Option<Record> {
        let observed = if row.status == CrossShardChildStatus::Started {
            self.observe(row.child).await
        } else {
            None
        };
        let state = observed.as_ref().map(|(state, _)| state.as_str());
        match row.action(state) {
            CrossShardChildAction::StartChild => self.start(row).await,
            CrossShardChildAction::CancelChild => {
                let op = InboxOp::CancelChild {
                    target: row.child,
                    reason: row.cancel_reason().to_owned(),
                };
                self.settle(row.child, "cancel", op, Record::CancelDelivered)
                    .await
            }
            CrossShardChildAction::ApplyCloseCascade => {
                let policy = row.parent_close_policy?;
                let op = InboxOp::CascadeChild {
                    target: row.child,
                    policy,
                };
                self.settle(row.child, "cascade", op, Record::Cascaded(policy))
                    .await
            }
            CrossShardChildAction::DeliverTerminal => {
                observed.and_then(|(_, event)| event).map(Record::Deliver)
            }
            CrossShardChildAction::Retire => Some(Record::Retire),
            CrossShardChildAction::Wait => None,
        }
    }

    /// Read `child` in its file: its state, and the event of its parent
    /// when it is terminal. `None` is a file that cannot answer now.
    async fn observe(&self, child: ExecutionId) -> Option<(String, Option<WorkflowEvent>)> {
        let place = self.file_of(child).await;
        match self
            .child_op(
                place,
                child,
                "observe",
                InboxOp::ObserveChild { target: child },
            )
            .await?
        {
            ChildAnswer::Settled { state, event } => Some((state, Some(event))),
            ChildAnswer::Live => Some((LIVE.to_owned(), None)),
            ChildAnswer::NotFound => {
                tracing::warn!(
                    %child,
                    "a cross-slot child no longer exists in its file; its parent gets a failure"
                );
                let failure = autumn_harvest::failure::decode_workflow_failure(GONE_ERROR);
                Some((
                    GONE.to_owned(),
                    Some(WorkflowEvent::child_workflow_failed_typed(child, &failure)),
                ))
            }
            _ => None,
        }
    }

    /// Create the child of `row` in its file.
    async fn start(&self, row: &CrossSlotChild) -> Option<Record> {
        let Some(spec) = row.spec.clone() else {
            return Some(Record::Failed(
                "the stored child spec is not a valid spec".to_owned(),
            ));
        };
        let op = InboxOp::StartChild {
            target: row.child,
            parent: row.parent,
            workflow_name: row.workflow_name.clone(),
            parent_close_policy: row.parent_close_policy,
            spec: Box::new(spec),
            // A stored reason wins over the born-cancelled text.
            cancel_reason: row.cancel_requested.then(|| {
                row.cancel_reason
                    .clone()
                    .unwrap_or_else(|| BORN_CANCELLED_REASON.to_owned())
            }),
        };
        let place = self.start_place(row.child).await;
        if matches!(place, Located::Absent) {
            return Some(Record::Failed(format!(
                "the slot {} of the child is not a slot of this deployment",
                row.child.shard()
            )));
        }
        match self.child_op(place, row.child, "start", op).await? {
            ChildAnswer::Started => Some(Record::Started),
            ChildAnswer::Deferred(reason) => Some(Record::Failed(reason)),
            ChildAnswer::Refused(reason) => {
                tracing::warn!(
                    child = %row.child,
                    parent = %row.parent,
                    %reason,
                    "the file of a cross-slot child refuses its start; its parent fails"
                );
                Some(Record::Refused(reason))
            }
            _ => None,
        }
    }

    /// Run the ending op `op` on `child`. A child that ended gives `done`.
    async fn settle(
        &self,
        child: ExecutionId,
        verb: &str,
        op: InboxOp,
        done: Record,
    ) -> Option<Record> {
        let place = self.file_of(child).await;
        match self.child_op(place, child, verb, op).await? {
            ChildAnswer::Settled { .. } | ChildAnswer::NotFound => Some(done),
            ChildAnswer::Live => Some(Record::Failed(format!(
                "the child is still live after the {verb}"
            ))),
            _ => None,
        }
    }

    /// Run `op` on `child` in the file at `place`. `None` is a file that
    /// cannot answer now.
    ///
    /// A file of this process runs the op through its driver. A file that
    /// another process or host drives gets the op through the inbox. A miss
    /// there is final: the child id names one file.
    async fn child_op(
        &self,
        place: Located,
        child: ExecutionId,
        verb: &str,
        op: InboxOp,
    ) -> Option<ChildAnswer> {
        let outcome = match place {
            Located::File(file) => file
                .run(move |runtime| runtime.run_inbox_op(&op))
                .await
                .ok()?
                .inspect_err(|error| {
                    tracing::debug!(%error, %child, "a cross-slot child op failed");
                })
                .ok()?,
            Located::Elsewhere(remote) => {
                self.through_inbox(&inbox_id_of(child, verb), &remote, &op, false)
                    .await?
            }
            Located::Absent => return Some(ChildAnswer::NotFound),
            Located::Uninspected => return None,
        };
        match outcome {
            InboxOutcome::Child(answer) => Some(answer),
            _ => None,
        }
    }

    /// The file where the child `child` starts. A request open creates a
    /// missing file of an owned slot.
    async fn start_place(&self, child: ExecutionId) -> Located {
        let Some(fleet) = self.fleet.get() else {
            return Located::Uninspected;
        };
        let Some((_, slots)) = fleet.slot_placement() else {
            return Located::Uninspected;
        };
        let key = match exec_target(slots, child) {
            ExecTarget::Slot(key) => key,
            ExecTarget::Control => return self.control_place(),
            ExecTarget::Unknown(_) => return Located::Absent,
        };
        match fleet.open(&key).await {
            Ok(file) => Located::of(file, || Remote::slot_file(&key)),
            Err(
                HarvestSqliteError::DrivenElsewhere { .. }
                | HarvestSqliteError::Fleet(FleetError::NotOwner { .. }),
            ) => Located::Elsewhere(Remote::slot_file(&key)),
            Err(error) => {
                tracing::debug!(%error, %key, "the relay cannot open the file of a child");
                Located::Uninspected
            }
        }
    }
}
