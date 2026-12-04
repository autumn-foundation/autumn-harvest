//! Payload, signal and key checks.

use autumn_harvest::builder::{DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES, DEFAULT_MAX_WORKFLOW_INPUT_BYTES};
use autumn_harvest::payload_depth::{MAX_PAYLOAD_DEPTH, nests_past_cap};
use autumn_harvest::{ExecutionId, SignalHandlerInfo};
use jiff::Timestamp;
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::store;

/// Returns `Ok` only when `value` nests at most [`MAX_PAYLOAD_DEPTH`] levels.
/// `kind` names the ingress boundary in the error.
pub(super) fn check_depth(kind: &'static str, value: &Value) -> SqliteResult<()> {
    if nests_past_cap(value) {
        return Err(SqliteError::PayloadTooDeep {
            kind,
            cap_depth: MAX_PAYLOAD_DEPTH,
        });
    }
    Ok(())
}

/// Returns `Ok` only when `input` fits the workflow-input cap.
pub(super) fn check_input_cap(input: &Value) -> SqliteResult<()> {
    check_depth("workflow_input", input)?;
    // Enforce the workflow-input cap BEFORE any write (issue #252). The Postgres
    // start path rejects an oversized input with `PayloadTooLarge` before it
    // persists anything. Without this check, this backend stores and replays an
    // unbounded input that other backends reject. The size is the serialized-JSON
    // byte length, as in the core. A zero cap means no cap. The default (2 MiB)
    // is above zero, so the check is active.
    if DEFAULT_MAX_WORKFLOW_INPUT_BYTES > 0 {
        let observed = serde_json::to_string(input).map_or(0, |s| s.len() as u64);
        if observed > DEFAULT_MAX_WORKFLOW_INPUT_BYTES {
            return Err(SqliteError::PayloadTooLarge {
                kind: "workflow_input",
                observed_bytes: observed,
                cap_bytes: DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
            });
        }
    }
    Ok(())
}

/// Returns `Ok` only when `exec` is a stored, non-terminal execution.
///
/// The single writer holds the only write handle, so no transition can
/// happen between this check and the caller's write.
pub(super) fn refuse_unless_running(conn: &Connection, exec: ExecutionId) -> SqliteResult<()> {
    let state = store::execution_state(conn, exec)?;
    if autumn_harvest::erase::is_terminal_state(&state) {
        return Err(SqliteError::WorkflowNotRunning {
            execution_id: exec,
            state,
        });
    }
    Ok(())
}

/// Apply the key rules to a signal (issues #1985 and #2028).
///
/// An empty key is no key. A promise signal uses its name as its key. A
/// normal signal cannot use a promise key. Returns the key to store.
pub(super) fn signal_key<'a>(
    name: &'a str,
    payload: &Value,
    idempotency_key: Option<&'a str>,
) -> SqliteResult<Option<&'a str>> {
    let key = idempotency_key.filter(|key| !key.is_empty());
    // The settlement decoder below recurses. Check the depth first.
    if name.starts_with(autumn_harvest::durable_promise::PROMISE_SIGNAL_PREFIX) {
        check_depth("signal_payload", payload)?;
    }
    autumn_harvest::durable_promise::settlement_idempotency_key(name, payload, key)
        .map_err(|e| SqliteError::InvalidSignal(e.to_string()))
}

/// The run of the `(workflow_name, workflow_id)` chain that already holds
/// `key`, if any (issue #2028). A promise key is scoped to its run, so it
/// skips this probe, as on Postgres.
pub(super) fn key_in_chain(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
    name: &str,
    key: Option<&str>,
) -> SqliteResult<Option<ExecutionId>> {
    match key {
        Some(key) if !name.starts_with(autumn_harvest::durable_promise::PROMISE_SIGNAL_PREFIX) => {
            store::find_signal_key_in_chain(conn, workflow_name, workflow_id, key)
        }
        _ => Ok(None),
    }
}

/// Stage one signal on `exec` inside the caller's transaction (issue #2028).
///
/// Returns `Ok(false)` when `exec` already holds `key`. The probe runs before
/// the state check, so a keyed retry after the run ends is a no-op, as on
/// Postgres. Returns `Ok(true)` when it stages the row.
pub(super) fn stage_keyed(
    conn: &Connection,
    exec: ExecutionId,
    name: &str,
    payload: &Value,
    key: Option<&str>,
    received_at: Timestamp,
    check: Option<&SignalHandlerInfo>,
) -> SqliteResult<bool> {
    if let Some(key) = key
        && store::has_signal_key(conn, exec, key)?
    {
        return Ok(false);
    }
    // Validate the target BEFORE staging (issue #1069). `harvest_signals`
    // has no FK or state check. No drive consumes a row staged for a sealed
    // run, so the wakeup would be lost silently. A terminal execution is
    // `WorkflowNotRunning`, as on Postgres. The single writer holds the only
    // write handle, so no transition can happen between this check and the
    // insert.
    refuse_unless_running(conn, exec)?;
    // The schema check comes after the key probe above, as on Postgres. A
    // retry of a delivered keyed signal stays a duplicate (issue #2467).
    if let Some(handler) = check
        && let Err(violations) = handler.validate_arg(payload)
    {
        return Err(SqliteError::SignalPayloadInvalid {
            signal: name.to_string(),
            violations,
        });
    }
    // Enforce the signal-payload cap at INGRESS (issues #252 and #1069),
    // before the `harvest_signals` row is staged.
    // Otherwise the next drive records an oversized `SignalReceived` event.
    // That bloats history and accepts a payload that Postgres rejects at its
    // boundary. The check runs AFTER the not-found and terminal checks. A
    // valid, running target is a precondition for ANY signal. So a typoed or
    // sealed target reports that, the more actionable error, and not the
    // size. The Postgres HTTP boundary checks the cap before the state. So
    // an oversized signal to a terminal run differs only in its error kind.
    // Both backends refuse it and stage no row. The size is the
    // serialized-JSON byte length, as in the core.
    check_depth("signal_payload", payload)?;
    if DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES > 0 {
        let observed = serde_json::to_string(payload).map_or(0, |s| s.len() as u64);
        if observed > DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES {
            return Err(SqliteError::PayloadTooLarge {
                kind: "signal_payload",
                observed_bytes: observed,
                cap_bytes: DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
            });
        }
    }
    // Millisecond precision (issue #1069). The wake-event ingest compares
    // `received_at` with a deadline timer's `fire_at`. Both are epoch
    // milliseconds. A whole-second floor can move an on-time signal past its
    // deadline.
    store::stage_signal(conn, exec, name, payload, received_at.as_millisecond(), key)?;
    Ok(true)
}
