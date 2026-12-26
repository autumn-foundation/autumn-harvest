//! The payload envelopes of the task market.
//!
//! A market row lives on the control database of a fleet. It must hold the
//! same envelopes that the file of its run holds, so the control database
//! never stores a decoded payload at rest. Postgres keeps each payload
//! column as an envelope, and a worker decodes it in memory only. This
//! module gives one seal and one open for each wire type. Both sides use
//! the `PayloadCodecs` entry points of the file:
//!
//! - A column value uses the column rule: the input of a task or a run, a
//!   heartbeat checkpoint and the context headers. With column encoding
//!   off, such a value stays in clear, as its column does.
//! - A value that the file stores in an event uses the event rule. These
//!   are the history and the planned events of a decision, the result of
//!   an attempt and each payload of a command. A staged write value takes
//!   this rule too. The active codec always
//!   encodes it, as the insert of its event does.
//! - The input digest of a frozen run or a frozen trigger target takes the
//!   event rule too. A plain digest of a low-entropy input yields to a
//!   guess, so it never goes out in clear next to a sealed payload.
//!
//! A text that the file keeps in clear stays in clear on the wire too. That
//! is the error text of a failed workflow, a log line and the search
//! attributes.
//!
//! A value that does not open never reaches a body or a cycle. A task or
//! a result fails its attempt with `PayloadDecodeFailed`, as an inline
//! claim does. A decision or a verdict gives a failed workflow task.
//!
//! A verdict whose local body ran is the exception. A cycle that does not
//! seal or open then keeps the record of each attempt with no output, see
//! [`WireCycle::unsealed`]. The driver fails the run, as the Postgres worker
//! fails a run whose local result does not encode.
//!
//! A market row lives only until its driver applies it. The file rotation
//! sweep does not reach it. So do not retire a codec key while the market
//! holds a row that names it, as for a Postgres `staged_task`. A row that
//! no longer opens fails its attempt, and the next publish seals the work
//! again under the active key.

use std::collections::HashMap;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::activity_progress::ActivityProgress;
use autumn_harvest::error::{HarvestError, HarvestResult};
use autumn_harvest::failure::{
    ActivityFailure, ERROR_TYPE_PAYLOAD_DECODE_FAILED, IntoActivityErrorString as _,
};
use autumn_harvest::payload_codec::{PayloadCodecs, is_codec_envelope};
use autumn_harvest::write_ledger::WireStagedWrite;
use serde_json::Value;

use crate::remote_decision::{RemoteVerdict, WireCycle};
use crate::remote_task::{RemoteResult, RemoteTask};

/// The error type of an attempt whose result could not be sealed.
pub const ERROR_TYPE_PAYLOAD_ENCODE_FAILED: &str = "PayloadEncodeFailed";

/// Seal the heartbeat checkpoint `details` under the column rule.
///
/// # Errors
///
/// Returns the codec error when the codec cannot encode the value.
pub fn seal_heartbeat(codecs: &PayloadCodecs, details: &Value) -> HarvestResult<Value> {
    codecs.encode_column(details)
}

/// Open a sealed heartbeat checkpoint.
///
/// # Errors
///
/// Returns the codec error when the codec cannot decode the value.
pub fn open_heartbeat(codecs: &PayloadCodecs, sealed: &Value) -> HarvestResult<Value> {
    codecs.decode_column(sealed)
}

/// Seal the live chunks of a remote attempt, for the relay of the task
/// market.
///
/// A chunk can hold payload data, so the batch takes the column rule, as a
/// heartbeat does.
///
/// # Errors
///
/// Returns the codec error when the codec cannot encode the batch.
pub fn seal_progress(codecs: &PayloadCodecs, chunks: &[ActivityProgress]) -> HarvestResult<Value> {
    codecs.encode_column(&serde_json::to_value(chunks)?)
}

/// Open a batch that [`seal_progress`] sealed.
///
/// # Errors
///
/// Returns the codec error when the codec cannot decode the batch, or a
/// serialization error when the batch holds no chunk list.
pub fn open_progress(
    codecs: &PayloadCodecs,
    sealed: &Value,
) -> HarvestResult<Vec<ActivityProgress>> {
    Ok(serde_json::from_value(codecs.decode_column(sealed)?)?)
}

/// The context headers of `task`, from the stored cell that it carries.
///
/// # Errors
///
/// Returns the codec error when the codec cannot decode the cell.
pub fn open_task_headers(
    codecs: &PayloadCodecs,
    task: &RemoteTask,
) -> HarvestResult<HashMap<String, String>> {
    codecs.decode_headers_opt(task.context_headers.as_ref())
}

/// Seal the outcome, the last heartbeat and the staged write values of
/// `result`.
///
/// A staged value takes the event rule, as the outcome does. A result that
/// does not seal becomes a retryable failure with the error type
/// [`ERROR_TYPE_PAYLOAD_ENCODE_FAILED`]. It keeps no heartbeat and no
/// staged write. So no value goes out in clear.
#[must_use]
pub fn seal_result(codecs: &PayloadCodecs, mut result: RemoteResult) -> RemoteResult {
    let sealed = seal_outcome(codecs, &result.outcome).and_then(|outcome| {
        let heartbeat = codecs.encode_column_opt(result.heartbeat.as_ref())?;
        let staged = seal_staged(codecs, std::mem::take(&mut result.staged_writes))?;
        Ok((outcome, heartbeat, staged))
    });
    match sealed {
        Ok((outcome, heartbeat, staged_writes)) => RemoteResult {
            outcome,
            heartbeat,
            staged_writes,
            ..result
        },
        Err(error) => {
            tracing::warn!(
                task_id = %result.task_id,
                error_kind = autumn_harvest::codec_rotation::sweep_error_kind(&error),
                "a remote result could not be sealed"
            );
            let failure = ActivityFailure::retryable(
                ERROR_TYPE_PAYLOAD_ENCODE_FAILED,
                "the remote activity result could not be encoded",
            )
            .into_error_payload();
            // The staged writes can still hold plain values. A failed
            // attempt stores no staged write, so the market gets none.
            RemoteResult {
                outcome: Err(failure),
                heartbeat: None,
                staged_writes: Vec::new(),
                ..result
            }
        }
    }
}

/// Open the outcome, the last heartbeat and the staged write values of a
/// sealed `result`.
///
/// A result that does not open becomes a retryable failure with the error
/// type `PayloadDecodeFailed`. It keeps no heartbeat and no staged write.
#[must_use]
pub fn open_result(codecs: &PayloadCodecs, mut result: RemoteResult) -> RemoteResult {
    let opened = open_outcome(codecs, &result.outcome).and_then(|outcome| {
        let heartbeat = codecs.decode_column_opt(result.heartbeat.as_ref())?;
        let staged = open_staged(codecs, std::mem::take(&mut result.staged_writes))?;
        Ok((outcome, heartbeat, staged))
    });
    match opened {
        Ok((outcome, heartbeat, staged_writes)) => RemoteResult {
            outcome,
            heartbeat,
            staged_writes,
            ..result
        },
        Err(error) => {
            tracing::warn!(
                task_id = %result.task_id,
                error_kind = autumn_harvest::codec_rotation::sweep_error_kind(&error),
                "a remote result could not be decoded"
            );
            let failure = ActivityFailure::retryable(
                ERROR_TYPE_PAYLOAD_DECODE_FAILED,
                "the remote activity result could not be decoded",
            )
            .into_error_payload();
            // A failed attempt stores no staged write.
            RemoteResult {
                outcome: Err(failure),
                heartbeat: None,
                staged_writes: Vec::new(),
                ..result
            }
        }
    }
}

/// The sealed form of an outcome. A value takes the event rule. A failure
/// text goes in one envelope, as an error column does.
fn seal_outcome(
    codecs: &PayloadCodecs,
    outcome: &Result<Value, String>,
) -> HarvestResult<Result<Value, String>> {
    Ok(match outcome {
        Ok(value) => Ok(codecs.encode_payload(value)?),
        Err(text) => Err(seal_text(codecs, text)?),
    })
}

/// The staged write values of `writes`, each under the event rule.
fn seal_staged(
    codecs: &PayloadCodecs,
    mut writes: Vec<WireStagedWrite>,
) -> HarvestResult<Vec<WireStagedWrite>> {
    for value in writes.iter_mut().flat_map(WireStagedWrite::values_mut) {
        *value = codecs.encode_payload(value)?;
    }
    Ok(writes)
}

/// Undo [`seal_staged`].
fn open_staged(
    codecs: &PayloadCodecs,
    mut writes: Vec<WireStagedWrite>,
) -> HarvestResult<Vec<WireStagedWrite>> {
    for value in writes.iter_mut().flat_map(WireStagedWrite::values_mut) {
        *value = codecs.decode_payload(value)?;
    }
    Ok(writes)
}

/// Undo [`seal_outcome`].
fn open_outcome(
    codecs: &PayloadCodecs,
    outcome: &Result<Value, String>,
) -> HarvestResult<Result<Value, String>> {
    Ok(match outcome {
        Ok(value) => Ok(codecs.decode_payload(value)?),
        Err(text) => Err(open_text(codecs, text)?),
    })
}

/// The sealed form of the text `text`: the JSON of its envelope, or the
/// text itself when the active codec leaves it as it is.
fn seal_text(codecs: &PayloadCodecs, text: &str) -> HarvestResult<String> {
    let sealed = codecs.encode_payload(&Value::String(text.to_owned()))?;
    Ok(if is_codec_envelope(&sealed) {
        sealed.to_string()
    } else {
        text.to_owned()
    })
}

/// Undo [`seal_text`]. A text that is not the JSON of an envelope stays.
fn open_text(codecs: &PayloadCodecs, text: &str) -> HarvestResult<String> {
    let Ok(parsed) = serde_json::from_str::<Value>(text) else {
        return Ok(text.to_owned());
    };
    if !is_codec_envelope(&parsed) {
        return Ok(text.to_owned());
    }
    Ok(match codecs.decode_payload(&parsed)? {
        Value::String(plain) => plain,
        other => other.to_string(),
    })
}

/// The stored form of each event of `events`, under the event rule.
///
/// # Errors
///
/// Returns the codec error when the codec cannot encode a payload.
pub fn seal_events<'a>(
    codecs: &PayloadCodecs,
    events: impl IntoIterator<Item = &'a WorkflowEvent>,
) -> HarvestResult<Vec<Value>> {
    events
        .into_iter()
        .map(|event| codecs.encode_event(event))
        .collect()
}

/// The plain payloads of one decision.
#[derive(Debug, Clone)]
pub struct OpenDecision {
    /// The input of the run.
    pub input: Value,
    /// The stored history, oldest first.
    pub history: Vec<WorkflowEvent>,
    /// The planned signal and timer events.
    pub ingest: Vec<WorkflowEvent>,
    /// The ambient context headers of the run.
    pub context_headers: HashMap<String, String>,
}

/// Open the payloads of a sealed decision.
///
/// # Errors
///
/// Returns the codec error when a payload does not decode.
pub fn open_decision(
    codecs: &PayloadCodecs,
    decision: &crate::remote_decision::RemoteDecision,
) -> HarvestResult<OpenDecision> {
    let open_events = |events: &[Value]| -> HarvestResult<Vec<WorkflowEvent>> {
        events
            .iter()
            .map(|event| codecs.decode_event(event.clone()))
            .collect()
    };
    Ok(OpenDecision {
        input: codecs.decode_column(&decision.input)?,
        history: open_events(&decision.history)?,
        ingest: open_events(&decision.ingest)?,
        context_headers: codecs.decode_headers_opt(decision.context_headers.as_ref())?,
    })
}

/// Seal each command payload of the cycle of `verdict` under the event
/// rule.
///
/// A cycle that does not seal becomes a failed workflow task. So no
/// payload goes out in clear. A cycle whose local body ran keeps the record
/// of each attempt, see [`WireCycle::unsealed`].
#[must_use]
pub fn seal_verdict(codecs: &PayloadCodecs, verdict: RemoteVerdict) -> RemoteVerdict {
    let RemoteVerdict { mut cycle, .. } = verdict;
    let sealed = cycle.payloads_mut().into_iter().try_for_each(|payload| {
        *payload = codecs.encode_payload(payload)?;
        Ok(())
    });
    let cycle = match sealed {
        Ok(()) => cycle,
        Err(error) => failed_cycle(cycle, "encoded", &error),
    };
    RemoteVerdict { cycle, ..verdict }
}

/// Open each command payload of a sealed cycle.
///
/// A cycle that does not open becomes a failed workflow task, so no cycle
/// settles on a payload that it could not read. A cycle whose local body
/// ran keeps the record of each attempt, see [`WireCycle::unsealed`].
#[must_use]
pub fn open_cycle(codecs: &PayloadCodecs, mut cycle: WireCycle) -> WireCycle {
    let opened: HarvestResult<()> = cycle.payloads_mut().into_iter().try_for_each(|payload| {
        *payload = codecs.decode_payload(payload)?;
        Ok(())
    });
    match opened {
        Ok(()) => cycle,
        Err(error) => failed_cycle(cycle, "decoded", &error),
    }
}

/// The cycle that replaces `cycle` when a payload of it could not be
/// `step`, such as `encoded`.
///
/// The text names the kind of `error` only. A codec message can hold any
/// text, so it never goes on the wire.
fn failed_cycle(mut cycle: WireCycle, step: &str, error: &HarvestError) -> WireCycle {
    let kind = autumn_harvest::codec_rotation::sweep_error_kind(error);
    // A frozen policy holds no payload, so it keeps no plaintext. The
    // failed task can still close the run, and its triggers read it.
    let types = cycle.take_target_types();
    let mut failed = if cycle.ran_a_local_body() {
        // The prefix is the text of the Postgres codec error, so the failed
        // run reads as it reads on Postgres.
        let (_, local) = cycle.take_recorded();
        WireCycle::unsealed(
            format!("payload codec failure: the remote decision could not be {step}: {kind}"),
            local,
        )
    } else {
        WireCycle::task_failed(format!("the remote decision could not be {step}: {kind}"))
    };
    failed.target_types = types;
    failed
}
