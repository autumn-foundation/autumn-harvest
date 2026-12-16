//! The outcome of an external await.

use diesel_async::AsyncPgConnection;

use super::lookup::load_execution;
use super::replace::reported_outcome_state;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::models::WorkflowExecution;
use crate::store;
use crate::types::ExecutionId;

/// The terminal outcome of an awaited target workflow (issue #757), resolved by
/// [`read_external_await_outcome`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalAwaitOutcome {
    /// Target reached `COMPLETED` — carries its recorded (inflated) output.
    Completed(serde_json::Value),
    /// Target reached a non-`COMPLETED` terminal state.
    Terminal {
        /// Machine-readable reason code
        /// (`target_failed`/`target_timed_out`/`target_cancelled`/`target_terminated`).
        reason_code: String,
        /// Human-readable message from the target's terminal cause.
        message: Option<String>,
        /// Stable error-type name from a typed target failure.
        error_type: Option<String>,
        /// Structured details from a typed target failure.
        details: Option<serde_json::Value>,
        /// Advisory non-retryable flag from a typed target failure.
        non_retryable: Option<bool>,
    },
}

/// Upper bound on `WorkflowContinuedAsNew` chain hops the await-outcome reader
/// follows before giving up (matches the plugin `/result` chain-walk bound).
const AWAIT_OUTCOME_CHAIN_MAX_HOPS: usize = 128;

/// Three-state result of [`read_external_await_outcome`] (issue #757).
///
/// It tells "still running" from "not found" without a second existence probe.
/// The outbox uses that to drive the grace window (`NotFound` + grace-expired →
/// `target_unknown`). The inline path uses it to choose re-park or append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalAwaitReadResult {
    /// Target reached a terminal state — carries the resolved outcome.
    Terminal(ExternalAwaitOutcome),
    /// Target exists but is still non-terminal (`RUNNING`/`PAUSED`/…), or an
    /// in-flight `CONTINUED_AS_NEW` successor is not yet visible.
    NotYetTerminal,
    /// No execution with this id was found (drives the outbox grace window).
    NotFound,
}

/// Observe-only reader (issue #757): resolve the terminal outcome of `target`
/// for `await_external_workflow`.
///
/// Returns:
/// - [`ExternalAwaitReadResult::NotYetTerminal`] when the target is still
///   `RUNNING`/`PAUSED`.
/// - [`ExternalAwaitReadResult::NotFound`] when no such execution exists. The
///   outbox grace window, not this reader, turns a persistent `NotFound` into
///   `target_unknown`.
/// - [`ExternalAwaitReadResult::Terminal`] otherwise.
///
/// A `CONTINUED_AS_NEW` target is followed through its successor chain
/// (same-shard) to the true terminal.
///
/// **Never mutates the target or creates any linkage** — a pure read.
///
/// This form decodes the target's output with the identity registry. An
/// envelope under another codec reads as still pending. Use
/// [`read_external_await_outcome_with_codecs`] on a deployment that encodes
/// columns (issue #1979).
///
/// # Errors
///
/// As [`read_external_await_outcome_with_codecs`].
pub async fn read_external_await_outcome(
    conn: &mut AsyncPgConnection,
    target: ExecutionId,
) -> HarvestResult<ExternalAwaitReadResult> {
    read_external_await_outcome_with_codecs(conn, target, &store::DEFAULT_PAYLOAD_CODECS).await
}

/// The target's decoded output for an external await (issue #1979), or
/// `None` when this registry cannot decode it.
///
/// A missing key must not fail the whole outbox tick, so the caller keeps the
/// await pending. The codec error text is not logged.
fn decoded_await_output(
    codecs: &crate::payload_codec::PayloadCodecs,
    target: ExecutionId,
    execution: &WorkflowExecution,
) -> Option<serde_json::Value> {
    codecs
        .decode_column_opt(execution.output.as_ref())
        .map_or_else(
            |_| {
                tracing::warn!(
                    target_exec_id = %target,
                    "external await: the target output could not be decoded; staying pending"
                );
                None
            },
            |output| Some(output.unwrap_or(serde_json::Value::Null)),
        )
}

/// [`read_external_await_outcome`], decoding the target's output column with
/// `codecs` (issue #1979).
///
/// An output this registry cannot decode reads as
/// [`ExternalAwaitReadResult::NotYetTerminal`], so the await stays pending
/// and the outbox retries it.
///
/// # Errors
///
/// Propagates database failures.
pub async fn read_external_await_outcome_with_codecs(
    conn: &mut AsyncPgConnection,
    target: ExecutionId,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<ExternalAwaitReadResult> {
    let mut current = target;
    for hop in 0..AWAIT_OUTCOME_CHAIN_MAX_HOPS {
        let execution = match load_execution(conn, current).await {
            Ok(e) => e,
            // The target itself (hop 0) is absent → drive the grace window.
            // A later hop (a `CONTINUED_AS_NEW` successor not yet visible) is
            // transient. The ORIGINAL target exists, so never report unknown.
            // Treat it as still in flight and let the outbox retry next tick.
            Err(HarvestError::NotFound(_)) => {
                return Ok(if hop == 0 {
                    ExternalAwaitReadResult::NotFound
                } else {
                    ExternalAwaitReadResult::NotYetTerminal
                });
            }
            Err(e) => return Err(e),
        };

        // A replaced run reports the outcome it had before the seal. Only a
        // real continue-as-new reaches the successor-chain arm below.
        let state = reported_outcome_state(conn, current, &execution.state).await?;
        let outcome = match state {
            "COMPLETED" => {
                // The `output` column can hold an envelope (issue #1979). The
                // awaiter freezes the plaintext into its history, where the
                // event codec encodes it again. A large output is copied
                // inline, not offloaded (issue #757).
                let Some(output) = decoded_await_output(codecs, current, &execution) else {
                    return Ok(ExternalAwaitReadResult::NotYetTerminal);
                };
                ExternalAwaitOutcome::Completed(output)
            }
            "FAILED" => {
                // The typed failure cause (issue #767) lives in the fields of
                // the terminal `WorkflowFailed` event. The `error` column of the
                // execution row carries only the human message. Read the
                // history of the target undecoded and extract the LAST
                // `WorkflowFailed`. `error`/`error_type`/`non_retryable` are in
                // the clear. `details` may be an opaque codec envelope on an
                // encrypted deployment, as in the plugin chain-walk.
                let history = store::load_history_undecoded(conn, current).await?;
                let typed = history.events.into_iter().rev().find_map(|event| {
                    if let WorkflowEvent::WorkflowFailed {
                        error,
                        error_type,
                        details,
                        non_retryable,
                    } = event
                    {
                        Some((error, error_type, details, non_retryable))
                    } else {
                        None
                    }
                });
                match typed {
                    Some((message, error_type, details, non_retryable)) => {
                        ExternalAwaitOutcome::Terminal {
                            reason_code: "target_failed".to_string(),
                            message: Some(message),
                            error_type,
                            details,
                            non_retryable,
                        }
                    }
                    // No WorkflowFailed event (defensive) — fall back to the row's
                    // human message.
                    None => ExternalAwaitOutcome::Terminal {
                        reason_code: "target_failed".to_string(),
                        message: execution.error.clone(),
                        error_type: None,
                        details: None,
                        non_retryable: None,
                    },
                }
            }
            // Non-`COMPLETED` terminals carry `error_type = Some(reason_code)`
            // (issue #757 review) so a coordinator can branch cancelled vs
            // timed-out vs terminated via `err.workflow_error_type()` instead of
            // string-matching the human message.
            "TIMED_OUT" => ExternalAwaitOutcome::Terminal {
                reason_code: "target_timed_out".to_string(),
                message: execution.error.clone(),
                error_type: Some("target_timed_out".to_string()),
                details: None,
                non_retryable: None,
            },
            "CANCELLED" => ExternalAwaitOutcome::Terminal {
                reason_code: "target_cancelled".to_string(),
                message: execution.error.clone(),
                error_type: Some("target_cancelled".to_string()),
                details: None,
                non_retryable: None,
            },
            "TERMINATED" => ExternalAwaitOutcome::Terminal {
                reason_code: "target_terminated".to_string(),
                message: execution.error.clone(),
                error_type: Some("target_terminated".to_string()),
                details: None,
                non_retryable: None,
            },
            "CONTINUED_AS_NEW" => {
                // Follow the successor chain (same shard) to the true terminal.
                let history = store::load_history_undecoded(conn, current).await?;
                let successor = history.events.into_iter().find_map(|event| {
                    if let WorkflowEvent::WorkflowContinuedAsNew { new_exec_id, .. } = event {
                        Some(new_exec_id)
                    } else {
                        None
                    }
                });
                match successor {
                    Some(next) => {
                        current = next;
                        continue;
                    }
                    // No successor recorded yet — treat as still-in-flight.
                    None => return Ok(ExternalAwaitReadResult::NotYetTerminal),
                }
            }
            // RUNNING / PAUSED / SUSPENDED (or any non-terminal): still in flight.
            _ => return Ok(ExternalAwaitReadResult::NotYetTerminal),
        };
        return Ok(ExternalAwaitReadResult::Terminal(outcome));
    }
    // Exceeded chain depth — treat as still in flight rather than fabricating a
    // terminal (the outbox retries next tick).
    Ok(ExternalAwaitReadResult::NotYetTerminal)
}
