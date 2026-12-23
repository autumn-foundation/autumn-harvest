//! Payload decoding of read routes, and the decode audit.

use super::audit_list::audit_context;
use super::auth::has_harvest_admin_access;
use super::db_access::acquire_conn;
use super::state::HarvestApiState;
use autumn_harvest::WorkflowEvent;
use autumn_harvest::audit::{self, OP_PAYLOAD_DECODE_READ, STATUS_SUCCEEDED};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::{NewAuditRecord, WorkflowExecution};
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Extension;
use diesel_async::AsyncPgConnection;
use serde_json::Value;

/// The pure decode-eligibility predicate.
///
/// The read-path decoder is available only when the deployment opt-in flag is set **and** the
/// request has harvest-admin access. It is a standalone `const fn`, so a truth-table unit test pins
/// the security decision without a session harness.
pub const fn decode_gate(flag: bool, is_admin: bool) -> bool {
    flag && is_admin
}

/// The error a route returns when a stored codec column does not decode. It never carries the
/// codec's own error text, which is embedder-controlled.
pub(super) fn undecodable_stored_payload() -> HarvestError {
    HarvestError::Config("a stored payload could not be decoded".to_string())
}

/// Resolve the codec registry for read-path decoding, or `None` when this request must see the stored
/// bytes.
///
/// This is the **only** way handlers obtain a decoder. It requires the
/// deployment opt-in ([`HarvestApiState::decode_payloads_on_read`]). It also
/// requires the admin predicate of the `require_admin` layer
/// ([`has_harvest_admin_access`]). So ungated describe routes are never gated
/// after the fact. A non-admin caller gets the stored payloads, possibly
/// ciphertext.
pub async fn read_path_decoder(
    api_state: &HarvestApiState,
    session: Option<Session>,
) -> Option<PayloadCodecs> {
    let flag = api_state.decode_payloads_on_read();
    if !flag {
        return None;
    }
    let is_admin = has_harvest_admin_access(api_state, session).await;
    // `flag` is known `true` here, so this re-check is redundant on purpose.
    // It keeps the pinned `decode_gate` predicate as the one production
    // consumer of the security decision. Do not "simplify" this to
    // `if !is_admin`. That would orphan the pinned gate.
    if !decode_gate(flag, is_admin) {
        return None;
    }
    Some(api_state.payload_codecs())
}

/// `true` when a payload-bearing field holds a stored envelope that this process has not yet
/// inflated or decoded. That is a payload-offload reference envelope or a codec envelope.
///
/// Both predicates are the crates' own authoritative shape checks, so this can
/// never drift from what the inflater / decoder actually recognises.
fn payload_field_is_opaque(value: &Value) -> bool {
    autumn_harvest::payload_store::extract_offload_ref(value).is_some()
        || autumn_harvest::payload_codec::is_codec_envelope(value)
}

/// Does this history need an inflate/decode pass before the DAG run-graph
/// derivation reads it?
///
/// The run graph derives two things from payload-bearing fields:
///
/// * `ActivityScheduled.input` — the compensation-dispatch filter
///   (`dag_retry::is_compensation_dispatch`), which excludes a compensator's
///   dispatch from a same-named forward node. On an opaque envelope the
///   predicate returns `false`. So with codec encryption or payload offload,
///   the exclusion silently stops working. A never-executed node then shows
///   the status, timings and attempts of the old compensation.
/// * `MarkerRecorded.details` — the `dag_skip:{idx}` task fingerprint. That one
///   already degrades gracefully to index-only matching when the field is
///   opaque, so decoding merely restores its reorder-safety.
///
/// The default deployment (identity codecs, no payload store) answers `false`. The caller then
/// skips the pass, so no history is re-serialized. The scan is one `get` per payload field, never
/// a deep walk.
pub(super) fn graph_history_needs_inflation(events: &[WorkflowEvent]) -> bool {
    events.iter().any(|event| match event {
        WorkflowEvent::ActivityScheduled { input, .. } => payload_field_is_opaque(input),
        WorkflowEvent::MarkerRecorded { details, .. } => payload_field_is_opaque(details),
        _ => false,
    })
}

/// Inflate and decode a history that was loaded RAW, after its connection is
/// released.
///
/// It inflates offloaded payloads and decodes codec envelopes. This is the awaitables discipline of
/// the `api` module (see the `drop(conn)` there). Blob inflation is network I/O. So a slow or
/// unavailable payload store must never hold a database pool slot. `store::load_history_inflated`
/// does the opposite. It fetches every blob in sequence while it holds the connection of the row
/// load. So a caller that cares about pool pressure loads raw, drops, and calls this.
///
/// Callers choose their own failure posture:
///
/// * The DAG **retry** endpoint must fail CLOSED. Its guard reads
///   `ActivityScheduled.input` to recognise a compensation envelope. A decode
///   failure that fell back to the raw history would hide the envelope. An
///   already-rolled-back run could then be retried onto rolled-back state.
/// * The DAG **run graph** (API + UI) falls back to the raw history with a
///   warning. It is a read-only observability surface. Failing the whole page
///   is worse than the narrow cross-version display inaccuracy.
///
/// Neither caller ever surfaces a payload. The retry plan carries only node names and an event id.
/// The run graph carries node names, statuses, timings, attempts, and a truncated `error`, which is
/// not a payload field. So, as with the replay drive of the awaitables endpoint, this needs no
/// read-decode opt-in or audit row.
///
/// # Residual offload references are an error, not a pass-through
///
/// A payload store is *optional*, so `offloader` is `None` on the default
/// deployment, and on a deployment that once had one. In the latter case
/// the stored history still carries `_harvest_offload_envelope` references.
/// The inflate pass is skipped, and [`PayloadCodecs::decode_event`] returns the
/// reference verbatim. It is not a codec envelope, so nothing rejects it.
/// Every payload-reading guard downstream would then be looking at an opaque
/// blob pointer while believing it had the real value.
///
/// Any reference that survives the pass is therefore an error. With an
/// offloader configured, this is unreachable. `inflate_event_value` resolves
/// the reference or rejects a foreign `store_id`. So the check fires only when
/// the configuration was removed. Otherwise it costs a few key lookups per
/// event.
pub(super) async fn inflate_and_decode_events(
    events: &[WorkflowEvent],
    codecs: &PayloadCodecs,
    offloader: Option<&autumn_harvest::payload_store::PayloadOffloader>,
) -> autumn_harvest::error::HarvestResult<Vec<WorkflowEvent>> {
    let mut out = Vec::with_capacity(events.len());
    for event in events {
        let mut value = serde_json::to_value(event)?;
        if let Some(offloader) = offloader {
            offloader.inflate_event_value(&mut value).await?;
        }
        // `.into_iter().next()` rather than `.first()`: `diesel::prelude::*` is
        // in scope here and its `RunQueryDsl::first` shadows `slice::first`.
        if let Some(residual) = autumn_harvest::payload_store::refs_in_event_value(&value)
            .into_iter()
            .next()
        {
            return Err(autumn_harvest::error::HarvestError::PayloadOffload(
                format!(
                    "history still carries an offloaded payload reference (key '{}', store '{}') \
                 after the inflate pass; no payload store is configured for that store id, so \
                 the real payload cannot be read — register the payload store this deployment \
                 wrote with",
                    residual.blob_key, residual.store_id
                ),
            ));
        }
        out.push(codecs.decode_event(value)?);
    }
    Ok(out)
}

/// Decode a timestamped run-graph history in place, degrading to the raw rows on any failure.
///
/// The two DAG run-graph readers share it: the API handler and the Vantage UI page. So they never
/// disagree about whether the compensation filter sees real payloads. Both load raw through
/// `store::load_history_with_timestamps`, which leaves payload fields undecoded. So both must
/// decode before deriving.
///
/// Skips the pass entirely when nothing in the history is opaque, so the default deployment does no
/// extra work. It degrades and never errors, because this is a read-only observability surface. The
/// worst case is the narrow cross-version display inaccuracy that the filter exists to fix. That is
/// strictly better than failing the page.
pub async fn decode_graph_history(
    rows: Vec<(jiff::Timestamp, WorkflowEvent)>,
    exec_id: ExecutionId,
    codecs: &PayloadCodecs,
    offloader: Option<&autumn_harvest::payload_store::PayloadOffloader>,
    surface: &'static str,
) -> Vec<(jiff::Timestamp, WorkflowEvent)> {
    let events: Vec<WorkflowEvent> = rows.iter().map(|(_, e)| e.clone()).collect();
    if !graph_history_needs_inflation(&events) {
        return rows;
    }
    match inflate_and_decode_events(&events, codecs, offloader).await {
        Ok(decoded) => rows
            .into_iter()
            .zip(decoded)
            .map(|((ts, _), event)| (ts, event))
            .collect(),
        Err(err) => {
            tracing::warn!(
                execution_id = %exec_id,
                error = %err,
                surface,
                "payload inflate/decode failed; rendering the run graph from the raw history \
                 (a compensator dispatch may be read as a same-named forward node)"
            );
            rows
        }
    }
}

/// Unwrap the optional `Session` extension extractor that handlers feed into
/// [`read_path_decoder`]. An absent extension (no session middleware
/// installed) resolves to `None`, which the admin predicate treats as
/// non-admin — never an error.
// A named fn (not an inline `.map`) so the nine call sites share one place
// documenting the absent-extension semantics.
#[allow(clippy::single_option_map)]
pub fn extension_session(maybe_session: Option<Extension<Session>>) -> Option<Session> {
    maybe_session.map(|Extension(session)| session)
}

/// Best-effort: writes one [`OP_PAYLOAD_DECODE_READ`] audit row when `outcome.touched` — i.e. when
/// this request actually decoded or marked at least one codec envelope. Never fails the read; never
/// records payload content (the outcome carries counts only, and none of the recorded fields derive
/// from payload bytes).
///
/// `source_override` pins the audit row's `source` where the headers do not
/// give the provenance. ui.rs call sites pass `Some(SOURCE_UI)`, as every
/// other audit row of that file does. API handlers pass `None` to keep the
/// header-derived default.
///
/// # Connection discipline
///
/// `conn` is the pooled connection the caller already holds, if any. The
/// audit row is written through it, as the SSE stream-open audit reuses its
/// handler's connection. A caller passing `Some` **must** hold a connection
/// to the shard named by `shard` (every such caller reads the execution
/// through `db_conn_for_execution` and passes `exec_id.shard()`). A caller
/// passing `None` **must not** hold a live pooled connection across this
/// await. With a pool of one connection, the second acquire would stall until
/// the pool timeout. It would then silently skip the audit.
#[allow(clippy::too_many_arguments)]
pub async fn audit_decoded_read(
    api_state: &HarvestApiState,
    conn: Option<&mut AsyncPgConnection>,
    headers: &axum::http::HeaderMap,
    target_type: &'static str,
    target_id: Option<&str>,
    route: &'static str,
    shard: Option<ShardId>,
    outcome: LossyDecodeOutcome,
    source_override: Option<&'static str>,
) {
    if !outcome.touched() {
        return;
    }
    // The record's shard column: the explicit target shard, else the default
    // shard the pool-acquiring branch below writes through.
    let resolved_shard = shard.or_else(|| {
        api_state
            .storage_pool()
            .ok()
            .map(|pool| pool.sharded_pool().default_shard())
    });
    let (actor, source, request_id) = audit_context(headers, api_state);
    let source = source_override.map_or(source, str::to_string);
    let record = NewAuditRecord {
        actor: &actor,
        operation: OP_PAYLOAD_DECODE_READ,
        target_type,
        target_id,
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status: STATUS_SUCCEEDED,
        error_summary: None,
        shard_id: resolved_shard.map(ShardId::as_i32),
        source: &source,
    };
    if let Some(conn) = conn {
        let _ = audit::insert_audit(conn, &record).await;
        return;
    }
    let Ok(pool) = api_state.storage_pool() else {
        return;
    };
    let Some(shard) = resolved_shard else {
        return;
    };
    let Ok(mut conn) = acquire_conn(pool.pool_for(shard)).await else {
        return;
    };
    let _ = audit::insert_audit(&mut conn, &record).await;
}

/// Build the `data:` payload for one SSE frame from a stored `harvest_events.event_data` value.
///
/// Extracts the inner payload from the adjacently-tagged envelope `{"type":"…","data":{…}}` (the
/// `event:` field already carries the type). With no decoder, the frame carries the stored payload
/// unchanged. With an active decoder, the payload copy of the frame is tolerantly decoded in place.
/// The stored row is never touched.
pub fn sse_frame_data(event_data: &serde_json::Value, decoder: Option<&PayloadCodecs>) -> String {
    let inner = event_data.get("data").unwrap_or(event_data);
    decoder.map_or_else(
        || serde_json::to_string(inner).unwrap_or_default(),
        |codecs| {
            let mut copy = inner.clone();
            codecs.decode_value_lossy(&mut copy);
            serde_json::to_string(&copy).unwrap_or_default()
        },
    )
}

/// Tolerantly decode a TEXT `error` field copy in place.
///
/// The field changes only when the stored string is exactly a serialized codec
/// envelope ([`PayloadCodecs::decode_error_string_lossy`]). Plain error text
/// and non-envelope JSON stay byte-identical.
pub fn decode_error_field(codecs: &PayloadCodecs, error: &mut String) -> LossyDecodeOutcome {
    let (rewritten, outcome) = codecs.decode_error_string_lossy(error);
    if let Some(rewritten) = rewritten {
        *error = rewritten;
    }
    outcome
}

/// The payload-bearing fields of one run row, on the response copy of a read.
///
/// Each backend implements it for its own row copy. The Postgres copy is a
/// [`WorkflowExecution`]. The SQLite copy is the JSON object of a describe
/// body. [`decode_run_payload_fields`] holds the one decode rule of both. A
/// new payload field needs a new method here, so no backend can skip it.
pub trait RunPayloadFields {
    /// The input cell. It is a codec column.
    fn input_cell(&mut self) -> Option<&mut Value>;
    /// The output cell. It is a codec column.
    fn output_cell(&mut self) -> Option<&mut Value>;
    /// The memo cell. It is a codec column.
    fn memo_cell(&mut self) -> Option<&mut Value>;
    /// The search attributes. A value can hold an envelope at any depth.
    fn search_attrs_value(&mut self) -> Option<&mut Value>;
    /// The error text. Only a whole envelope string decodes.
    fn error_text(&mut self) -> Option<&mut String>;
}

impl RunPayloadFields for WorkflowExecution {
    fn input_cell(&mut self) -> Option<&mut Value> {
        Some(&mut self.input)
    }

    fn output_cell(&mut self) -> Option<&mut Value> {
        self.output.as_mut()
    }

    fn memo_cell(&mut self) -> Option<&mut Value> {
        self.memo.as_mut()
    }

    fn search_attrs_value(&mut self) -> Option<&mut Value> {
        self.search_attrs.as_mut()
    }

    fn error_text(&mut self) -> Option<&mut String> {
        self.error.as_mut()
    }
}

/// Tolerantly decode the payload-bearing fields of a run row copy for an admin read response.
///
/// The codec columns go through [`PayloadCodecs::decode_column_lossy`]. The search attributes go
/// through [`PayloadCodecs::decode_value_lossy`]. The TEXT `error` goes through
/// [`decode_error_field`]. Returns the merged outcome. Both backends call it.
pub fn decode_run_payload_fields(
    run: &mut impl RunPayloadFields,
    codecs: &PayloadCodecs,
) -> LossyDecodeOutcome {
    let mut outcome = LossyDecodeOutcome::default();
    if let Some(input) = run.input_cell() {
        outcome = outcome.merged(codecs.decode_column_lossy(input));
    }
    if let Some(output) = run.output_cell() {
        outcome = outcome.merged(codecs.decode_column_lossy(output));
    }
    if let Some(memo) = run.memo_cell() {
        outcome = outcome.merged(codecs.decode_column_lossy(memo));
    }
    if let Some(search_attrs) = run.search_attrs_value() {
        outcome = outcome.merged(codecs.decode_value_lossy(search_attrs));
    }
    if let Some(error) = run.error_text() {
        outcome = outcome.merged(decode_error_field(codecs, error));
    }
    outcome
}

/// Tolerantly decode the payload-bearing fields of a workflow execution row copy for an admin read
/// response. See [`decode_run_payload_fields`]. Returns the merged outcome.
pub fn decode_workflow_execution_fields(
    execution: &mut WorkflowExecution,
    codecs: &PayloadCodecs,
) -> LossyDecodeOutcome {
    decode_run_payload_fields(execution, codecs)
}

/// Tolerantly decode the `output` and the `error` of a compact result for an admin read response.
///
/// The output is a codec column. The error is text. The result routes of both backends call it.
pub fn decode_workflow_result_fields(
    result: &mut autumn_harvest::WorkflowResult,
    codecs: &PayloadCodecs,
) -> LossyDecodeOutcome {
    let mut outcome = LossyDecodeOutcome::default();
    if let Some(output) = result.output.as_mut() {
        outcome = outcome.merged(codecs.decode_column_lossy(output));
    }
    if let Some(error) = result.error.as_mut() {
        outcome = outcome.merged(decode_error_field(codecs, error));
    }
    outcome
}
