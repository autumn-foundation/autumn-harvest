//! Triage tags and the legal hold of a run (issues #759 and #747).
//!
//! The rules follow the Postgres `annotate_workflow_execution`,
//! `set_legal_hold` and `release_legal_hold`:
//!
//! - A triage write resolves each field with the shared rule of
//!   `autumn_harvest::triage_patch`. It writes the run row only.
//! - A hold write stores the time, the expiry, the reason and the actor. A
//!   set over an active hold changes nothing and keeps its provenance.
//! - A release clears the four hold columns. It reports a release when a
//!   hold was set, even an expired one.
//!
//! No write appends an event, so a history replays as before. One
//! transaction holds each read and its write, as the Postgres row lock does.

use autumn_harvest::triage_patch::resolve_triage_field;
use autumn_harvest::{LegalHoldOutcome, TriageFieldChange, TriageOutcome, TriagePatch};
use autumn_harvest::{legal_hold_active, time::from_microsecond_clamped};
use jiff::Timestamp;

use crate::ExecutionId;
use crate::error::SqliteResult;
use crate::triage::{self as stored, HoldRow};

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Set, change or clear the triage tags of `exec`, as the Postgres
    /// `annotate_workflow_execution` does.
    ///
    /// An absent field keeps its value. `Some(None)` clears it, and a value
    /// sets it. The outcome names each field that this call changed, so an
    /// identical repeat changes nothing. The call appends no event and works
    /// on a run in any state.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`](crate::SqliteError::ExecutionNotFound)
    /// for an unknown run, and [`SqliteError::Sqlite`](crate::SqliteError::Sqlite)
    /// when the write fails.
    pub fn annotate_workflow(
        &mut self,
        exec: ExecutionId,
        patch: TriagePatch,
    ) -> SqliteResult<TriageOutcome> {
        let tx = self.conn.transaction()?;
        let (owner, severity, note) = stored::triage_row(&tx, exec)?;
        let any = patch.owner.is_some() || patch.severity.is_some() || patch.note.is_some();
        let (owner, owner_change) = resolve_triage_field("owner", patch.owner, owner);
        let (severity, severity_change) =
            resolve_triage_field("severity", patch.severity, severity);
        let (note, note_change) = resolve_triage_field("note", patch.note, note);
        let changed_fields: Vec<TriageFieldChange> = [owner_change, severity_change, note_change]
            .into_iter()
            .flatten()
            .collect();
        let tags = (owner, severity, note);
        if any {
            stored::set_triage(&tx, exec, &tags)?;
        }
        tx.commit()?;
        let (owner, severity, triage_note) = tags;
        Ok(TriageOutcome {
            execution_id: exec.to_string(),
            owner,
            severity,
            triage_note,
            changed_fields,
        })
    }

    /// Place a legal hold on `exec`, as the Postgres `set_legal_hold` does.
    ///
    /// An active hold stays as it is. The call then answers `newly_held:
    /// false` with the stored provenance. Otherwise it stores a new hold at
    /// the runtime clock. An empty `reason` stores no reason. A `hold_until`
    /// in the past stores the hold but places no active hold, so the outcome
    /// reports `held: false`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`](crate::SqliteError::ExecutionNotFound)
    /// for an unknown run, and [`SqliteError::Sqlite`](crate::SqliteError::Sqlite)
    /// when the write fails.
    pub fn set_legal_hold(
        &mut self,
        exec: ExecutionId,
        reason: &str,
        hold_until: Option<Timestamp>,
        actor: &str,
    ) -> SqliteResult<LegalHoldOutcome> {
        let now = (self.now_fn)();
        let tx = self.conn.transaction()?;
        let row = stored::hold_row(&tx, exec)?;
        let set_at = row.set_at.map(from_microsecond_clamped);
        let until = row.until.map(from_microsecond_clamped);
        if legal_hold_active(set_at, until, now) {
            return Ok(LegalHoldOutcome {
                execution_id: exec.to_string(),
                held: true,
                legal_hold_reason: row.reason,
                legal_hold_actor: row.actor,
                legal_hold_set_at: set_at,
                legal_hold_until: until,
                newly_held: false,
                released: false,
            });
        }
        let reason = (!reason.is_empty()).then(|| reason.to_owned());
        let hold = HoldRow {
            set_at: Some(now.as_microsecond()),
            until: hold_until.map(Timestamp::as_microsecond),
            reason,
            actor: Some(actor.to_owned()),
        };
        stored::set_hold(&tx, exec, &hold)?;
        tx.commit()?;
        let active = legal_hold_active(Some(now), hold_until, now);
        Ok(LegalHoldOutcome {
            execution_id: exec.to_string(),
            held: active,
            legal_hold_reason: hold.reason,
            legal_hold_actor: hold.actor,
            legal_hold_set_at: Some(now),
            legal_hold_until: hold_until,
            newly_held: active,
            released: false,
        })
    }

    /// Release the legal hold of `exec`, as the Postgres `release_legal_hold`
    /// does.
    ///
    /// The call clears the four hold columns. It reports `released: true`
    /// when a hold was set, expired or not, and `false` when no hold was set.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`](crate::SqliteError::ExecutionNotFound)
    /// for an unknown run, and [`SqliteError::Sqlite`](crate::SqliteError::Sqlite)
    /// when the write fails.
    pub fn release_legal_hold(&mut self, exec: ExecutionId) -> SqliteResult<LegalHoldOutcome> {
        let tx = self.conn.transaction()?;
        let was_set = stored::hold_row(&tx, exec)?.set_at.is_some();
        if was_set {
            let none = HoldRow {
                set_at: None,
                until: None,
                reason: None,
                actor: None,
            };
            stored::set_hold(&tx, exec, &none)?;
        }
        tx.commit()?;
        Ok(LegalHoldOutcome {
            execution_id: exec.to_string(),
            held: false,
            legal_hold_reason: None,
            legal_hold_actor: None,
            legal_hold_set_at: None,
            legal_hold_until: None,
            newly_held: false,
            released: was_set,
        })
    }
}
