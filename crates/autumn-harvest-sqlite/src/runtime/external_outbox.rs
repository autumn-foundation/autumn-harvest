//! The two ends of a relayed external request.
//!
//! In slot mode, a signal, a cancel or an await to a run in another file
//! stays pending in the outbox of the caller file. The plugin relay reads
//! it with [`SqliteRuntime::next_external_requests`]. That read resumes
//! after the page of the call before, so awaits of live runs never hide a
//! newer request. The relay delivers it in the target file through the
//! target-side calls here. It then records the
//! outcome with [`SqliteRuntime::resolve_external_request`], in one
//! transaction of the caller file.

use std::time::Duration;

use autumn_harvest::types::ExternalAwaitId;
use autumn_harvest::{ExecutionId, WorkflowEvent};
use serde_json::Value;

use super::{Fire, SqliteRuntime};
use crate::composition;
use crate::cross_slot_child;
use crate::error::SqliteResult;
use crate::outbox::{
    self, AwaitAnswer, CancelAnswer, ChildAnswer, ExternalRequest, InboxOp, InboxOutcome,
    SignalAnswer,
};
use crate::store;

impl SqliteRuntime {
    /// The pending external requests of the `RUNNING` runs of this file,
    /// oldest first, at most `limit`.
    ///
    /// A request whose outcome is recorded is not pending. A single file
    /// resolves each request in the caller transaction, except an await of
    /// a live run, which each cycle checks again.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if a read fails.
    pub fn external_requests(&self, limit: usize) -> SqliteResult<Vec<ExternalRequest>> {
        self.requests_of(outbox::pending(&self.conn, limit)?)
    }

    /// The next page of the pending external requests of the `RUNNING`
    /// runs of this file, at most `limit`.
    ///
    /// Each call resumes after the last row of the call before. At the end
    /// of the outbox it wraps to the oldest row. So awaits of runs that
    /// never end cannot hide a newer request from the relay.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if a read fails.
    pub fn next_external_requests(&self, limit: usize) -> SqliteResult<Vec<ExternalRequest>> {
        let rows = outbox::pending_page(&self.conn, self.relay_cursor.get().as_ref(), limit)?;
        self.relay_cursor.set(rows.last().copied());
        self.requests_of(rows)
    }

    /// The request of each row of `rows`. A row whose event is not a
    /// request gives none.
    fn requests_of(&self, rows: Vec<outbox::PendingRow>) -> SqliteResult<Vec<ExternalRequest>> {
        let mut requests = Vec::new();
        for row in rows {
            if let Some(event) = outbox::request_event(&self.conn, row.caller, row.seq)?
                && let Some(request) = ExternalRequest::from_event(row, event)
            {
                requests.push(request);
            }
        }
        Ok(requests)
    }

    /// Record `outcome` for `request` in one transaction of this file.
    ///
    /// The transaction checks that the request is still pending and that
    /// its caller is `RUNNING`. It then appends `outcome`, and the outbox
    /// trigger deletes the row in the same transaction. A later call for
    /// the same request appends nothing. The next pass drives the caller.
    ///
    /// Returns `true` when it appended the outcome. An outcome of another
    /// request appends nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the transaction fails.
    pub fn resolve_external_request(
        &mut self,
        request: &ExternalRequest,
        outcome: &WorkflowEvent,
    ) -> SqliteResult<bool> {
        if !request.is_outcome(outcome) {
            return Ok(false);
        }
        let tx = self.conn.transaction()?;
        if !outbox::is_pending(&tx, request.caller, request.seq)?
            || composition::state_of(&tx, request.caller)?.as_deref() != Some("RUNNING")
        {
            return Ok(false);
        }
        store::append_event(&tx, request.caller, outcome)?;
        tx.commit()?;
        Ok(true)
    }

    /// Fail `request` with `target_unknown` once its age passes `grace`.
    ///
    /// The relay calls this when no file holds the target and every file
    /// answered. A run that another file creates in the window still gets
    /// the request, as on Postgres. The clock of the runtime gives the age.
    ///
    /// Returns `true` when it appended the failure.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the transaction fails.
    pub fn fail_unknown_target(
        &mut self,
        request: &ExternalRequest,
        grace: Duration,
    ) -> SqliteResult<bool> {
        let now_us = (self.now_fn)().as_microsecond();
        if !outbox::grace_expired(request.requested_at_us, now_us, grace) {
            return Ok(false);
        }
        self.resolve_external_request(request, &request.target_unknown())
    }

    /// Deliver a relayed signal to `target`, a run of this file.
    ///
    /// `key` dedups the delivery. See
    /// [`ExternalRequest::signal_dedup_key`]. `by_id` names a target that a
    /// `(workflow_name, workflow_id)` key resolved, so a terminal target
    /// fails `not_running`, not `target_terminal`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the transaction fails.
    pub fn deliver_external_signal(
        &mut self,
        target: ExecutionId,
        by_id: bool,
        signal_name: &str,
        payload: &Value,
        key: &str,
    ) -> SqliteResult<SignalAnswer> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let answer =
            composition::deliver_signal(&tx, target, by_id, (signal_name, payload), key, now)?;
        tx.commit()?;
        Ok(answer)
    }

    /// Deliver a relayed cancel to `target`, a run of this file.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the transaction fails.
    pub fn cancel_external_target(&mut self, target: ExecutionId) -> SqliteResult<CancelAnswer> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let effects = super::completion::terminal_effects!(self);
        let answer = composition::cancel_target(&tx, target, now, Fire::All(&effects))?;
        tx.commit()?;
        Ok(answer)
    }

    /// The answer of this file to the await `await_id` of `target`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if a read fails.
    pub fn external_await_answer(
        &self,
        await_id: ExternalAwaitId,
        target: ExecutionId,
    ) -> SqliteResult<AwaitAnswer> {
        composition::await_answer(&self.conn, await_id, target)
    }

    /// The run of the `(workflow_name, workflow_id)` chain in this file that
    /// holds the signal key `key`, if any.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn signal_key_holder(
        &self,
        workflow_name: &str,
        workflow_id: &str,
        key: &str,
    ) -> SqliteResult<Option<ExecutionId>> {
        store::find_signal_key_in_chain(&self.conn, workflow_name, workflow_id, key)
    }
    /// The ownership epoch of the open of this file, or `None` with no
    /// ownership.
    #[must_use]
    pub const fn open_epoch(&self) -> Option<u64> {
        match &self.fence {
            Some(fence) => fence.epoch(),
            None => None,
        }
    }

    /// Run `op` in one transaction of this file, with no record.
    ///
    /// The relay calls it for a file that this process drives. Each op
    /// answers as its target-side call does.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the transaction fails.
    pub fn run_inbox_op(&mut self, op: &InboxOp) -> SqliteResult<InboxOutcome> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let effects = super::completion::terminal_effects!(self);
        let outcome = op_in(&tx, op, now, &effects)?;
        tx.commit()?;
        Ok(outcome)
    }

    /// Apply the inbox row `id` once, and return its outcome.
    ///
    /// One transaction reads the applied set, runs `op` and records the
    /// outcome. A row that the set holds returns the stored outcome and
    /// changes nothing. So a crash between the apply and the DONE write on
    /// the control database never applies the row twice. An await of a
    /// live run is not final: it records nothing, and the next sweep reads
    /// the run again. A stored miss changed nothing, so a second apply
    /// runs `op` again and replaces it. A run that appears later then gets
    /// the row once.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the transaction fails.
    pub fn apply_inbox(&mut self, id: &str, op: &InboxOp) -> SqliteResult<InboxOutcome> {
        self.apply_inbox_traced(id, op).map(|(outcome, _)| outcome)
    }

    /// As [`apply_inbox`](Self::apply_inbox), and the run whose data the
    /// outcome holds, if any.
    ///
    /// Only the outcome of an await holds data: the output or the error of
    /// the last run of the chain of its target. The plugin stores that run
    /// with the DONE row, so an erasure of the run finds the row.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the transaction fails.
    pub fn apply_inbox_traced(
        &mut self,
        id: &str,
        op: &InboxOp,
    ) -> SqliteResult<(InboxOutcome, Option<ExecutionId>)> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        if let Some(stored) = outbox::applied_row(&tx, &self.payload_codecs, id)? {
            if !stored.0.is_miss() {
                return Ok(stored);
            }
            outbox::forget_applied(&tx, &[id.to_owned()])?;
        }
        let effects = super::completion::terminal_effects!(self);
        let outcome = op_in(&tx, op, now, &effects)?;
        let source = source_of(&tx, op, &outcome)?;
        if outcome.is_final() {
            outbox::record_applied(&tx, &self.payload_codecs, id, &outcome, source, now)?;
        }
        tx.commit()?;
        Ok((outcome, source))
    }

    /// The stored outcome of the inbox row `id`, when this file applied it.
    ///
    /// A front write applies through the plugin, not through
    /// [`apply_inbox`](Self::apply_inbox). The plugin reads the applied set
    /// with this call first, so a row that this file applied never applies
    /// again.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails, or a corrupt outcome.
    pub fn inbox_applied(&self, id: &str) -> SqliteResult<Option<InboxOutcome>> {
        Ok(outbox::applied_row(&self.conn, &self.payload_codecs, id)?.map(|(outcome, _)| outcome))
    }

    /// Record that this file applied the inbox row `id` with `outcome`.
    /// `target` names the run that the op wrote, if any. An erasure of that
    /// run tombstones the payload of the outcome.
    ///
    /// The plugin calls it right after the write of a front row. The write
    /// and the record are two commits on the driver of the file. An erasure
    /// of `target` can commit between them, and it finds no record. So the
    /// record checks the run row in its own transaction. The record of an
    /// erased run takes the tombstone in each payload field.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the write fails, or when the applied
    /// set holds the row already.
    pub fn record_inbox_applied(
        &mut self,
        id: &str,
        outcome: &InboxOutcome,
        target: Option<ExecutionId>,
    ) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let erased = match target {
            Some(exec) => crate::erase::run_erased(&tx, exec)?,
            None => false,
        };
        if erased {
            outbox::record_applied(
                &tx,
                &self.payload_codecs,
                id,
                &outcome.erased()?,
                target,
                now,
            )?;
        } else {
            outbox::record_applied(&tx, &self.payload_codecs, id, outcome, target, now)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// The ids of the applied rows of this file older than `before_ms`
    /// epoch milliseconds, oldest first, at most `limit`.
    ///
    /// The plugin forgets each one that the inbox of the control database
    /// no longer holds. Such a row can never apply again, so the applied
    /// set needs it no more.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn inbox_applied_before(&self, before_ms: i64, limit: usize) -> SqliteResult<Vec<String>> {
        outbox::applied_before(&self.conn, before_ms, limit)
    }

    /// Delete the applied rows `ids` of this file. Returns how many went.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if a delete fails.
    pub fn forget_inbox_applied(&mut self, ids: &[String]) -> SqliteResult<usize> {
        let tx = self.conn.transaction()?;
        let deleted = outbox::forget_applied(&tx, ids)?;
        tx.commit()?;
        Ok(deleted)
    }

    /// The epoch of a re-apply that this open owes, if any.
    ///
    /// A takeover can restore an older copy of the file, which lacks some
    /// applies. So the first open under a newer epoch than the file records
    /// re-applies the DONE rows of the inbox. An open with no ownership
    /// owes none.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn inbox_reapply_epoch(&self) -> SqliteResult<Option<u64>> {
        let Some(epoch) = self.open_epoch() else {
            return Ok(None);
        };
        Ok((outbox::reapplied_epoch(&self.conn)? < epoch).then_some(epoch))
    }

    /// Re-apply each row of `rows` that the applied set lacks, then record
    /// `epoch`. Returns how many rows it applied.
    ///
    /// Each row applies in its own transaction, as
    /// [`apply_inbox`](Self::apply_inbox). A crash before the epoch record
    /// leaves the re-apply owed, and the applied set skips each row that
    /// it took. An epoch at or below the recorded one applies nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if a transaction fails.
    pub fn reapply_inbox(&mut self, epoch: u64, rows: &[(String, InboxOp)]) -> SqliteResult<usize> {
        if outbox::reapplied_epoch(&self.conn)? >= epoch {
            return Ok(0);
        }
        let mut applied = 0;
        for (id, op) in rows {
            if outbox::applied_row(&self.conn, &self.payload_codecs, id)?.is_none() {
                self.apply_inbox(id, op)?;
                applied += 1;
            }
        }
        outbox::raise_reapplied_epoch(&self.conn, epoch)?;
        Ok(applied)
    }
}

/// The run whose data `outcome`, the outcome of `op`, holds. A final await
/// outcome holds data of the last run of the chain of its target. A settled
/// child holds the output or the error of the child.
fn source_of(
    tx: &rusqlite::Transaction<'_>,
    op: &InboxOp,
    outcome: &InboxOutcome,
) -> SqliteResult<Option<ExecutionId>> {
    match (op, outcome) {
        (InboxOp::Await { target, .. }, InboxOutcome::Await(AwaitAnswer::Outcome(_))) => Ok(Some(
            composition::await_source(tx, *target)?.unwrap_or(*target),
        )),
        (_, InboxOutcome::Child(ChildAnswer::Settled { .. })) => Ok(Some(op.target())),
        _ => Ok(None),
    }
}

/// Run `op` in the transaction `tx`, at `now` epoch milliseconds.
fn op_in(
    tx: &rusqlite::Transaction<'_>,
    op: &InboxOp,
    now: i64,
    effects: &super::completion::TerminalEffects<'_>,
) -> SqliteResult<InboxOutcome> {
    let fire = Fire::All(effects);
    Ok(match op {
        InboxOp::Signal {
            target,
            by_id,
            signal_name,
            payload,
            key,
        } => InboxOutcome::Signal(composition::deliver_signal(
            tx,
            *target,
            *by_id,
            (signal_name, payload),
            key,
            now,
        )?),
        InboxOp::Cancel { target } => {
            InboxOutcome::Cancel(composition::cancel_target(tx, *target, now, fire)?)
        }
        InboxOp::Await { await_id, target } => {
            InboxOutcome::Await(composition::await_answer(tx, *await_id, *target)?)
        }
        InboxOp::StartChild {
            target,
            parent,
            workflow_name,
            parent_close_policy,
            spec,
            cancel_reason,
        } => InboxOutcome::Child(cross_slot_child::start_on_target(
            tx,
            effects,
            &cross_slot_child::ChildStart {
                child: *target,
                parent: *parent,
                workflow_name,
                parent_close_policy: *parent_close_policy,
                spec,
                cancel_reason: cancel_reason.as_deref(),
            },
            now,
        )?),
        InboxOp::ObserveChild { target } => {
            InboxOutcome::Child(cross_slot_child::observe(tx, *target)?)
        }
        InboxOp::CancelChild { target, reason } => InboxOutcome::Child(
            cross_slot_child::cancel_on_target(tx, *target, reason, now, fire)?,
        ),
        InboxOp::CascadeChild { target, policy } => InboxOutcome::Child(
            cross_slot_child::cascade_on_target(tx, *target, *policy, now, fire)?,
        ),
    })
}
