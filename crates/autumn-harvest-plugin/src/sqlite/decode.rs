//! Read-path payload decode on the SQLite routes, as on Postgres.
//!
//! The gate is the Postgres gate: `decode_payloads_on_read` and an admin
//! caller. A read decodes its response copies only. It never writes a
//! decoded value back.
//!
//! The stored history holds codec envelopes. With column encoding on, the
//! input, the output and the memo of a run hold envelopes too. The describe
//! read and the result read decode them, as on Postgres.

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{OP_PAYLOAD_DECODE_READ, STATUS_SUCCEEDED, TARGET_WORKFLOW};
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::http::HeaderMap;

use super::api::ApiState;
use super::ops::{Audit, AuditOutcome, audit_outcome, audit_row};

/// The codecs of a read, or `None` when the caller must see the stored
/// values.
pub(super) async fn decoder(
    state: &ApiState,
    session: Option<axum::Extension<Session>>,
) -> Option<PayloadCodecs> {
    crate::api::read_path_decoder(&state.flags, crate::api::extension_session(session)).await
}

/// Write one `payload.decode_read` audit row for `exec`, best effort.
///
/// A read that met no envelope writes none, as on Postgres. The row holds
/// counts only, never a payload.
pub(super) async fn audit_decoded(
    state: &ApiState,
    headers: &HeaderMap,
    exec: ExecutionId,
    route: &'static str,
    outcome: LossyDecodeOutcome,
) {
    audit_decoded_from(state, headers, exec, route, outcome, None).await;
}

/// [`audit_decoded`] with the source of the row in place of the header
/// source. A Vantage page records `ui`, as on Postgres.
pub(super) async fn audit_decoded_from(
    state: &ApiState,
    headers: &HeaderMap,
    exec: ExecutionId,
    route: &'static str,
    outcome: LossyDecodeOutcome,
    source: Option<&'static str>,
) {
    if !outcome.touched() {
        return;
    }
    let target = exec.to_string();
    let row = Audit {
        operation: OP_PAYLOAD_DECODE_READ,
        target_type: TARGET_WORKFLOW,
        target_id: Some(&target),
        route,
    };
    let outcome = AuditOutcome {
        status: STATUS_SUCCEEDED,
        shard_id: Some(super::fanout::request_shard(state)),
        source,
        ..AuditOutcome::default()
    };
    audit_outcome(state, headers, &row, &outcome).await;
}

/// Write one `payload.decode_read` audit row for a request that names no
/// run, best effort.
///
/// A batch read writes one row for the whole request, with no target, as on
/// Postgres.
pub(super) async fn audit_decoded_request(
    state: &ApiState,
    headers: &HeaderMap,
    route: &'static str,
    outcome: LossyDecodeOutcome,
) {
    if !outcome.touched() {
        return;
    }
    let row = Audit {
        operation: OP_PAYLOAD_DECODE_READ,
        target_type: TARGET_WORKFLOW,
        target_id: None,
        route,
    };
    audit_row(
        state,
        headers,
        &row,
        STATUS_SUCCEEDED,
        None,
        Some(super::fanout::request_shard(state)),
    )
    .await;
}
