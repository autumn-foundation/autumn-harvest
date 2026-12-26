//! The relay of the completion trigger outbox.
//!
//! A full quota at a trigger target defers the start to an outbox row. Each
//! drive pass relays the due rows, as the Postgres timeout pass does with
//! `enforce_completion_triggers_outbox_with_codecs`. The rules follow it:
//!
//! - One pass reads at most [`CLAIM_BATCH_LIMIT`] rows. [`RETRY_SLOTS`] of
//!   them go to rows whose backoff ended, so neither backlog starves the
//!   other. A retry slot that no retry needs goes to an untried row.
//! - A target that exists in any state is a delivery. The row goes, and the
//!   relay counts a bypass.
//! - An active gate drops the start. The row goes, its fires row records
//!   `admission_blocked`, and the relay counts the block.
//! - An input over the cap of the fire never fits. The row goes, and its
//!   fires row records `payload_too_large`.
//! - A full quota, an input that does not decode and any other start error
//!   keep the row. Its next attempt moves [`BACKOFF_MS`] past the runtime
//!   clock.
//! - The start takes the run defaults, the fleet ceilings and the
//!   concurrency policy that hold at relay time, and the tenant of the row.
//! - A row of a remote verdict keeps the target type that the decider
//!   froze. Its gate and its start read that type first, see `frozen_or`.
//!   A row whose input differs from the frozen input resolves its keys
//!   with the key expressions of the registry, see `target_keys`. A row
//!   with no key expression for its input backs off. The row holds the
//!   digest of the frozen input under the column rule, and a digest that
//!   does not decode keeps the row.
//! - A row that waits for its target type backs off until this process
//!   registers the type, see `awaits_type`. Its start then takes the limits
//!   and the input cap of the registration. After [`AWAITS_TYPE_GRACE_MS`]
//!   the row stops its wait. Its start then has no declared values, as a
//!   Postgres worker starts a type that it does not register.
//!
//! One writer holds the file, so a relay needs no claim lock. Each row
//! commits in its own transaction, and the counters follow the commit.

use autumn_harvest::admission_gate::{AdmissionGate, StartProducer};
use autumn_harvest::completion_trigger::{OUTCOME_ADMISSION_BLOCKED, OUTCOME_PAYLOAD_TOO_LARGE};
use rusqlite::{Connection, TransactionBehavior};

use crate::completion_trigger::{self as stored, OutboxRow};
use crate::error::{SqliteError, SqliteResult};
use crate::remote_decision::FrozenRun;
use crate::store;

use super::SqliteRuntime;
use super::checks::check_input_cap;
use super::completion::{
    TargetStart, TerminalEffects, start_target_run, target_owner, target_queue, terminal_effects,
};

/// The rows that one pass reads, as on Postgres.
const CLAIM_BATCH_LIMIT: usize = 50;

/// The slots of a batch that go to rows whose backoff ended, as on Postgres.
const RETRY_SLOTS: usize = 10;

/// The backoff of a refused relay, in milliseconds. Postgres uses 5 s for a
/// full quota and for each other refusal.
const BACKOFF_MS: i64 = 5_000;

/// The longest wait of a row for its target type, in milliseconds.
///
/// The wait gives a driver of an older build the time of a rolling upgrade
/// to register the type. A driver can also never register it, for example
/// when only a far worker of another queue serves the type. So the wait
/// ends, and the start then reads the registry of this process.
const AWAITS_TYPE_GRACE_MS: i64 = 600_000;

/// What the relay did with one row.
enum Relayed {
    /// The target runs. The row is gone.
    Delivered,
    /// A gate dropped the start. The row is gone.
    Blocked { scope_kind: String, reason: String },
    /// The input never fits. The row is gone.
    TooLarge,
    /// The row waits for its next attempt.
    BackedOff,
}

/// The first active gate that matches the relayed start of `row` on the
/// queue `queue`, or `None`. The owner of the frozen target type `frozen`
/// wins.
///
/// The relay starts admitted work that cannot retry. So a gate store that
/// does not answer gives the gates of its last good read, and the relay
/// matches them. The Postgres relay matches its cached gates the same way.
fn relay_gate(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    row: &OutboxRow,
    (queue, frozen): (&str, Option<&FrozenRun>),
) -> SqliteResult<Option<AdmissionGate>> {
    let name = row.target_workflow_name.as_str();
    let owner = target_owner(effects, name, frozen);
    let run = super::admission::gate::NewRun {
        workflow_name: name,
        queue,
        owner,
    };
    super::admission::gate::blocking_gate(
        conn,
        effects.gates,
        run,
        super::admission::gate::OnUnread::Proceed,
    )
}

/// The frozen type of `row`, with its digest open.
///
/// The row seals the digest of the planned input under the column rule, as
/// it seals the input. A digest that does not decode logs a warning and
/// gives `Err`, so the row stays pending.
fn open_frozen(
    effects: &TerminalEffects<'_>,
    row: &OutboxRow,
) -> autumn_harvest::error::HarvestResult<Option<FrozenRun>> {
    row.frozen
        .as_ref()
        .map(|run| run.map_digest(|digest| effects.codecs.decode_column(digest)))
        .transpose()
        .inspect_err(|error| {
            tracing::warn!(
                outbox_id = %row.id,
                error = %error,
                "outbox input digest could not be decoded; the row stays pending"
            );
        })
}

/// The input cap of the relayed start of `row` at `now`, in epoch
/// milliseconds. `None` when the row waits for a target type that this
/// process does not register, see `awaits_type`. The row then backs off.
///
/// The fire of a row that waits for its type knew no cap of the type. So
/// the cap of the registration applies to it. A row that waited for
/// [`AWAITS_TYPE_GRACE_MS`] keeps the cap of its fire.
fn relay_cap(effects: &TerminalEffects<'_>, row: &OutboxRow, now: i64) -> Option<u64> {
    if !row.awaits_type {
        return Some(row.max_workflow_input_bytes);
    }
    if let Some(policy) = effects.policies.get(&row.target_workflow_name) {
        return Some(policy.admission().input_cap());
    }
    if now.saturating_sub(row.created_at_us / 1000) >= AWAITS_TYPE_GRACE_MS {
        tracing::warn!(
            outbox_id = %row.id,
            target_workflow = %row.target_workflow_name,
            "completion trigger outbox: no registration of the target type came within the \
             grace; the target starts with no declared values"
        );
        return Some(row.max_workflow_input_bytes);
    }
    tracing::debug!(
        outbox_id = %row.id,
        target_workflow = %row.target_workflow_name,
        "completion trigger outbox: this process does not register the target type; \
         the row backs off"
    );
    None
}

/// Drop the row `row` when its input is over `cap`. Its fires row records
/// `payload_too_large`. Returns `None` for an input that fits.
///
/// # Errors
///
/// Returns a persistence error, or a cap check error other than an
/// oversized input.
fn drop_oversized(
    conn: &Connection,
    row: &OutboxRow,
    input: &serde_json::Value,
    cap: u64,
) -> SqliteResult<Option<Relayed>> {
    let Err(error) = check_input_cap(input, cap) else {
        return Ok(None);
    };
    if !matches!(error, SqliteError::PayloadTooLarge { .. }) {
        return Err(error);
    }
    tracing::error!(
        target_workflow = %row.target_workflow_name,
        error = %error,
        "completion trigger outbox: oversized input payload; deleting outbox row"
    );
    stored::delete_outbox(conn, &row.id)?;
    stored::set_fire_outcome(
        conn,
        row.source_exec_id,
        row.trigger_id,
        OUTCOME_PAYLOAD_TOO_LARGE,
    )?;
    Ok(Some(Relayed::TooLarge))
}

/// Relay one outbox row in the open transaction `conn`.
fn relay_row(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    row: &OutboxRow,
    now: i64,
) -> SqliteResult<Relayed> {
    let backoff = |conn: &Connection| {
        stored::stamp_outbox_backoff(conn, &row.id, now + BACKOFF_MS).map(|()| Relayed::BackedOff)
    };
    let input = match effects.codecs.decode_column(&row.target_input) {
        Ok(input) => input,
        Err(error) => {
            tracing::warn!(
                outbox_id = %row.id,
                error = %error,
                "outbox input could not be decoded; the row stays pending"
            );
            return backoff(conn);
        }
    };
    // The frozen type applies to each input. Only its keys depend on the
    // planned input, see `target_keys`.
    let Ok(opened) = open_frozen(effects, row) else {
        return backoff(conn);
    };
    let frozen = opened.as_ref();
    let name = row.target_workflow_name.as_str();
    if store::newest_execution_by_key(conn, name, &row.target_workflow_id)?.is_some() {
        stored::delete_outbox(conn, &row.id)?;
        return Ok(Relayed::Delivered);
    }
    let Some(cap) = relay_cap(effects, row, now) else {
        return backoff(conn);
    };
    // The relay resolves the queue of the target run again, as the Postgres
    // relay does. A row with no queue takes the queue of a schedule.
    let queue = target_queue(conn, effects, row.queue_name.as_deref(), name);
    if let Some(gate) = relay_gate(conn, effects, row, (&queue, frozen))? {
        stored::delete_outbox(conn, &row.id)?;
        stored::set_fire_outcome(
            conn,
            row.source_exec_id,
            row.trigger_id,
            OUTCOME_ADMISSION_BLOCKED,
        )?;
        return Ok(Relayed::Blocked {
            scope_kind: gate.scope.kind_str().to_string(),
            reason: gate.reason,
        });
    }
    if let Some(relayed) = drop_oversized(conn, row, &input, cap)? {
        return Ok(relayed);
    }
    let started = start_target_run(
        conn,
        effects,
        TargetStart {
            name,
            workflow_id: &row.target_workflow_id,
            input,
            tenant: row.tenant.as_deref(),
            queue: &queue,
            source: row.source_exec_id,
            frozen,
        },
        now,
    );
    match started {
        Ok(Some(_)) => {
            stored::delete_outbox(conn, &row.id)?;
            Ok(Relayed::Delivered)
        }
        Ok(None) => {
            tracing::debug!(
                outbox_id = %row.id,
                "completion trigger outbox: no key expression resolves the keys of the target; \
                 the row backs off"
            );
            backoff(conn)
        }
        Err(SqliteError::QuotaExceeded { key, .. }) => {
            tracing::debug!(
                outbox_id = %row.id,
                quota_key = %key,
                "completion trigger outbox: the target quota is still full; the row backs off"
            );
            backoff(conn)
        }
        Err(error) => {
            tracing::error!(
                outbox_id = %row.id,
                error = %error,
                "completion trigger outbox: the target start failed; the row backs off"
            );
            backoff(conn)
        }
    }
}

impl SqliteRuntime {
    /// Relay the due rows of the completion trigger outbox at `now`, in
    /// epoch milliseconds. Returns `true` when a row left the outbox.
    ///
    /// # Errors
    ///
    /// Returns a persistence error. A refused start is no error: its row
    /// backs off.
    pub(super) fn relay_completion_trigger_outbox(&mut self, now: i64) -> SqliteResult<bool> {
        let rows = stored::due_outbox(&self.conn, now, CLAIM_BATCH_LIMIT, RETRY_SLOTS)?;
        let mut progress = false;
        for row in rows {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let effects = terminal_effects!(self);
            let relayed = relay_row(&tx, &effects, &row, now)?;
            tx.commit()?;
            progress |= !matches!(relayed, Relayed::BackedOff);
            match relayed {
                Relayed::Delivered => self
                    .metrics
                    .record_admission_bypassed(StartProducer::CompletionTriggerOutbox.as_str()),
                Relayed::Blocked { scope_kind, reason } => {
                    tracing::info!(
                        reason = %reason,
                        "completion trigger outbox: an admission gate blocked the target; dropped the row"
                    );
                    self.metrics.record_admission_blocked(
                        &scope_kind,
                        autumn_harvest::admission_gate::reason_label(&reason),
                    );
                }
                Relayed::TooLarge | Relayed::BackedOff => {}
            }
        }
        self.forget_sealed_strikes()?;
        Ok(progress)
    }
}
