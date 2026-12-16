//! Payload, signal and key checks.

use autumn_harvest::builder::DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES;
use autumn_harvest::payload_depth::{MAX_PAYLOAD_DEPTH, nests_past_cap, within_cap};
use autumn_harvest::{ExecutionId, SignalHandlerInfo};
use jiff::Timestamp;
use rusqlite::Connection;
use serde_json::Value;

use super::outcome::StartOptions;
use crate::error::{SqliteError, SqliteResult};
use crate::store;

/// The refusal of a payload of `kind` that nests past [`MAX_PAYLOAD_DEPTH`].
pub(super) const fn too_deep(kind: &'static str) -> SqliteError {
    SqliteError::PayloadTooDeep {
        kind,
        cap_depth: MAX_PAYLOAD_DEPTH,
    }
}

/// Returns `Ok` only when `value` nests at most [`MAX_PAYLOAD_DEPTH`] levels.
/// `kind` names the ingress boundary in the error.
pub(super) fn check_depth(kind: &'static str, value: &Value) -> SqliteResult<()> {
    if nests_past_cap(value) {
        return Err(too_deep(kind));
    }
    Ok(())
}

/// `value` when it nests at most [`MAX_PAYLOAD_DEPTH`] levels. Otherwise the
/// value drops without recursion, and the call refuses it as `kind`.
///
/// A `Value` drops, clones, checks and serializes by recursion. A caller value
/// of many thousand levels overflows the stack in each of them. So each entry
/// point calls this function on an owned caller value before any other code.
pub(super) fn capped(kind: &'static str, value: Value) -> SqliteResult<Value> {
    within_cap(value).ok_or_else(|| too_deep(kind))
}

/// Caller payloads that can drop without deep recursion.
pub(super) trait Payloads {
    /// Drop each payload. A payload past the cap drops without recursion.
    fn dispose(self);
}

impl Payloads for Value {
    fn dispose(self) {
        drop(within_cap(self));
    }
}

impl<T: Payloads> Payloads for Option<T> {
    fn dispose(self) {
        if let Some(payload) = self {
            payload.dispose();
        }
    }
}

impl Payloads for StartOptions {
    fn dispose(self) {
        self.memo.dispose();
        for (_, value) in self.search_attributes {
            value.dispose();
        }
    }
}

impl<A: Payloads, B: Payloads> Payloads for (A, B) {
    fn dispose(self) {
        self.0.dispose();
        self.1.dispose();
    }
}

/// `payloads` when `check` passes. Otherwise each payload drops without
/// recursion, and the call returns the error of `check`.
///
/// A call that owns more than one payload uses it. A refusal of one payload
/// must not drop another one by recursion.
fn checked<T: Payloads>(
    payloads: T,
    check: impl FnOnce(&T) -> SqliteResult<()>,
) -> SqliteResult<T> {
    match check(&payloads) {
        Ok(()) => Ok(payloads),
        Err(error) => {
            payloads.dispose();
            Err(error)
        }
    }
}

/// The two payloads of one call, when neither nests past the cap. Otherwise
/// both drop without recursion. Each pair is a kind and its payload.
pub(super) fn capped_pair(
    (first_kind, first): (&'static str, Value),
    (second_kind, second): (&'static str, Value),
) -> SqliteResult<(Value, Value)> {
    checked((first, second), |(first, second)| {
        check_depth(first_kind, first)?;
        check_depth(second_kind, second)
    })
}

/// The input and the options of a start, when no payload nests past the cap.
/// Otherwise each payload drops without recursion.
///
/// The other start checks keep their order. They run after this call.
pub(super) fn capped_start(
    input: Value,
    options: StartOptions,
) -> SqliteResult<(Value, StartOptions)> {
    checked((input, options), |(input, options)| {
        check_depth("workflow_input", input)?;
        if let Some(memo) = &options.memo {
            check_depth("memo", memo)?;
        }
        options
            .search_attributes
            .values()
            .try_for_each(|value| check_depth("search_attribute", value))
    })
}

/// Returns `Ok` only when `input` fits the workflow-input cap `cap`.
///
/// `cap` is the input cap of the workflow type: the larger of its declared
/// cap and the global cap.
pub(super) fn check_input_cap(input: &Value, cap: u64) -> SqliteResult<()> {
    check_depth("workflow_input", input)?;
    // Enforce the workflow-input cap BEFORE any write (issue #252). The Postgres
    // start path rejects an oversized input with `PayloadTooLarge` before it
    // persists anything. Without this check, this backend stores and replays an
    // unbounded input that other backends reject. The size is the serialized-JSON
    // byte length, as in the core. A zero cap means no cap.
    if cap > 0 {
        let observed = serde_json::to_string(input).map_or(0, |s| s.len() as u64);
        if observed > cap {
            return Err(SqliteError::PayloadTooLarge {
                kind: "workflow_input",
                observed_bytes: observed,
                cap_bytes: cap,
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
    // The settlement decoder below recurses. Each caller checks the depth of
    // `payload` first.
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
    // serialized-JSON byte length, as in the core. Each entry point checks the
    // depth before any other check, with `capped`.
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
