//! The payload codec envelope of the event log.
//!
//! The Postgres store encodes each payload field of an event before the
//! insert. It decodes each field after a replay load. This backend does the
//! same work in two SQL functions of the connection:
//!
//! - [`ENCODE_EVENT`] wraps the `event_json` of each insert.
//! - [`DECODE_EVENT`] wraps the `event_json` of each replay load.
//!
//! The functions hold the codecs, so the one insert statement and the few
//! load statements cover each write and each replay. No call site passes
//! codecs. A connection without the functions fails each append and each
//! load. It never stores plaintext in place of an envelope, and it never
//! replays ciphertext.
//!
//! [`install`] puts the identity codecs on each connection that the schema
//! step prepares. A runtime and a reader replace them with
//! `set_payload_codecs`.
//!
//! The history page and the timed history read the stored rows with no
//! function. So an operator read sees the envelopes, as on Postgres.
//!
//! The codec columns of a run use two more functions, as the Postgres
//! `PayloadCodecs::encode_column` and `decode_column` do:
//!
//! - [`ENCODE_COLUMN`] wraps the bound value of each write of a codec
//!   column. It encodes under the active key while column encoding is on.
//!   While it is off, it puts a value with the shape of an envelope in an
//!   identity envelope. So no read takes that value for an envelope.
//! - [`DECODE_COLUMN`] wraps the column of each engine read. A cell with no
//!   envelope comes back as it is, so a row written in clear still reads.
//!
//! Each function takes `NULL` to `NULL`. An operator read selects the bare
//! column, so it sees the stored envelope.
//!
//! [`install_with_store`] also gives the functions a payload store, behind
//! its `PayloadOffloader`, as the Postgres worker composes them:
//!
//! - [`ENCODE_EVENT`] encodes each payload field, then moves each field over
//!   the offload threshold to the store. A small reference replaces it.
//! - [`ENCODE_EVENT_INLINE`] encodes and keeps each field inline. The result
//!   writer uses it, because its reference is already out of line.
//! - [`DECODE_EVENT`] reads each referenced field back from the store, then
//!   decodes it.
//! - [`OFFLOAD_THRESHOLD`] gives the threshold, or `NULL` with no store.
//!
//! The functions call the shared `PayloadOffloader`, so no offload rule is
//! copied. The trigger `harvest_events_payload_refs_trg` of the schema adds
//! the reference rows of each stored event.

use std::sync::Arc;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::payload_store::PayloadOffloader;
use rusqlite::Connection;
use rusqlite::functions::{Context, FunctionFlags};

use crate::error::SqliteResult;

/// The SQL function that encodes the text of one event for an insert.
pub const ENCODE_EVENT: &str = "harvest_encode_event";

/// The SQL function that decodes the stored text of one event for a replay.
pub const DECODE_EVENT: &str = "harvest_decode_event";

/// The SQL function that encodes one codec-column value for a write.
pub const ENCODE_COLUMN: &str = "harvest_encode_column";

/// The SQL function that decodes one stored codec-column cell for a read.
pub const DECODE_COLUMN: &str = "harvest_decode_column";

/// The SQL function that tells whether a stored codec-column cell already
/// holds a value. It returns `1` or `0`.
pub const COLUMN_HOLDS: &str = "harvest_column_holds";

/// The SQL function that re-encodes one stored codec-column cell for a copy
/// into a new row, under the shared rule of Postgres. A clear legacy cell is
/// encoded, and an envelope is wrapped once.
pub const RECODE_COLUMN: &str = "harvest_recode_column";

/// The SQL function that encodes one event and offloads no field.
pub const ENCODE_EVENT_INLINE: &str = "harvest_encode_event_inline";

/// The SQL function that gives the offload threshold in bytes, or `NULL`.
pub const OFFLOAD_THRESHOLD: &str = "harvest_offload_threshold";

/// Put `codecs` on `conn`, with no payload store. A second call replaces
/// the codecs and the store of the first.
///
/// `SQLITE_DIRECTONLY` keeps the functions out of triggers and views. So
/// only a statement of this crate can call them.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when `SQLite`
/// refuses a function.
pub fn install(conn: &Connection, codecs: PayloadCodecs) -> SqliteResult<()> {
    install_with_store(conn, codecs, None)
}

/// Put `codecs` and the payload store `store` on `conn`. A second call
/// replaces the codecs and the store of the first.
///
/// A store call runs to its end inside the function, so the write lock of
/// the file stays held during an upload. Postgres also uploads inside the
/// transaction of a pinned decision.
///
/// # Errors
///
/// As [`install`].
pub fn install_with_store(
    conn: &Connection,
    codecs: PayloadCodecs,
    store: Option<Arc<PayloadOffloader>>,
) -> SqliteResult<()> {
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DIRECTONLY;
    let encoder = codecs.clone();
    let offloader = store.clone();
    conn.create_scalar_function(ENCODE_EVENT, 1, flags, move |ctx| {
        let text = event_text(ctx)?;
        encode_and_offload(&encoder, offloader.as_deref(), text).map_err(user_error)
    })?;
    let inline_encoder = codecs.clone();
    conn.create_scalar_function(ENCODE_EVENT_INLINE, 1, flags, move |ctx| {
        let text = event_text(ctx)?;
        encode(&inline_encoder, text)
            .map(|encoded| encoded.unwrap_or_else(|| text.to_owned()))
            .map_err(user_error)
    })?;
    let decoder = codecs.clone();
    let inflater = store.clone();
    conn.create_scalar_function(DECODE_EVENT, 1, flags, move |ctx| {
        let text = event_text(ctx)?;
        inflate_and_decode(&decoder, inflater.as_deref(), text).map_err(user_error)
    })?;
    let threshold = store.map(|offloader| i64::try_from(offloader.threshold()).unwrap_or(i64::MAX));
    conn.create_scalar_function(OFFLOAD_THRESHOLD, 0, flags, move |_ctx| Ok(threshold))?;
    let column_encoder = codecs.clone();
    conn.create_scalar_function(ENCODE_COLUMN, 1, flags, move |ctx| {
        column_text(ctx)?
            .map(|text| {
                encode_column(&column_encoder, text)
                    .map(|encoded| encoded.unwrap_or_else(|| text.to_owned()))
                    .map_err(user_error)
            })
            .transpose()
    })?;
    let column_decoder = codecs.clone();
    conn.create_scalar_function(DECODE_COLUMN, 1, flags, move |ctx| {
        column_text(ctx)?
            .map(|text| {
                decode_column(&column_decoder, text)
                    .map(|decoded| decoded.unwrap_or_else(|| text.to_owned()))
                    .map_err(user_error)
            })
            .transpose()
    })?;
    let column_copier = codecs.clone();
    conn.create_scalar_function(RECODE_COLUMN, 1, flags, move |ctx| {
        column_text(ctx)?
            .map(|text| {
                let stored = serde_json::from_str(text)
                    .map_err(|error| rusqlite::Error::UserFunctionError(error.into()))?;
                column_copier
                    .recode_column_for_copy(&stored)
                    .map(|copy| copy.to_string())
                    .map_err(user_error)
            })
            .transpose()
    })?;
    let column_matcher = codecs;
    conn.create_scalar_function(COLUMN_HOLDS, 2, flags, move |ctx| {
        let stored = json_argument(ctx, 0)?;
        let value = json_argument(ctx, 1)?;
        column_matcher
            .stored_column_holds(&stored, &value)
            .map_err(user_error)
    })?;
    Ok(())
}

/// Put the identity codecs on `conn`, as a fresh connection has them.
///
/// # Errors
///
/// As [`install`].
pub fn install_identity(conn: &Connection) -> SqliteResult<()> {
    install(conn, PayloadCodecs::default())
}

/// The offload threshold of the store of `conn`, or `None` with no store.
///
/// A payload larger than the threshold goes to the store. So a cap counts
/// its reference, not its bytes, as on Postgres.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// connection has no codec functions.
pub fn offload_threshold(conn: &Connection) -> SqliteResult<Option<u64>> {
    let threshold: Option<i64> = conn
        .prepare_cached("SELECT harvest_offload_threshold()")?
        .query_row([], |row| row.get(0))?;
    Ok(threshold.map(|bytes| u64::try_from(bytes).unwrap_or_default()))
}

/// Run the store call `future` to its end, from a synchronous SQL function.
///
/// On a worker thread of a multi-thread runtime, the runtime first moves
/// its other tasks to other threads. Elsewhere the call runs on this thread.
/// So on a current-thread runtime, a store call must finish without the
/// reactor of that runtime.
fn wait<F: std::future::Future>(future: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(future))
        }
        _ => futures::executor::block_on(future),
    }
}

/// [`OFFLOAD_ENVELOPE_KEY`](autumn_harvest::payload_store::OFFLOAD_ENVELOPE_KEY)
/// in quotes, as the serializer writes it.
pub const QUOTED_OFFLOAD_KEY: &str = "\"_harvest_offload_envelope\"";

/// The stored text of the event `text`: encoded under `codecs`, then each
/// field over the threshold of `store` moved to the store.
///
/// The offload follows the encode, as on Postgres. So the store holds the
/// ciphertext of a codec. A field that names the offload key goes to the
/// store at any size, so no bare look-alike is stored.
fn encode_and_offload(
    codecs: &PayloadCodecs,
    store: Option<&PayloadOffloader>,
    text: &str,
) -> autumn_harvest::error::HarvestResult<String> {
    let encoded = encode(codecs, text)?.unwrap_or_else(|| text.to_owned());
    let Some(store) = store else {
        return Ok(encoded);
    };
    // A field is never longer than its event. So a short event that names
    // no reference keeps each field inline, with no parse.
    if encoded.len() as u64 <= store.threshold() && !encoded.contains(QUOTED_OFFLOAD_KEY) {
        return Ok(encoded);
    }
    let mut value: serde_json::Value = serde_json::from_str(&encoded)?;
    if wait(store.offload_event_value(&mut value))?.is_empty() {
        return Ok(encoded);
    }
    Ok(serde_json::to_string(&value)?)
}

/// The text of the stored event `text`: each reference read back from
/// `store`, then decoded under `codecs`.
///
/// With no store, a reference stays as it is, as the Postgres load with no
/// offloader leaves it.
fn inflate_and_decode(
    codecs: &PayloadCodecs,
    store: Option<&PayloadOffloader>,
    text: &str,
) -> autumn_harvest::error::HarvestResult<String> {
    let inflated = match store {
        Some(store) if text.contains(QUOTED_OFFLOAD_KEY) => {
            let mut value: serde_json::Value = serde_json::from_str(text)?;
            wait(store.inflate_event_value(&mut value))?;
            Some(serde_json::to_string(&value)?)
        }
        _ => None,
    };
    let current = inflated.as_deref().unwrap_or(text);
    Ok(decode(codecs, current)?.unwrap_or_else(|| current.to_owned()))
}

/// The text argument of a codec function.
fn event_text<'a>(ctx: &'a Context<'_>) -> rusqlite::Result<&'a str> {
    let value = ctx.get_raw(0);
    value.as_str().map_err(|error| {
        let kind = value.data_type();
        rusqlite::Error::UserFunctionError(
            format!("event_json is {kind}, not text: {error}").into(),
        )
    })
}

/// The text argument of a column function. `None` for `NULL`.
fn column_text<'a>(ctx: &'a Context<'_>) -> rusqlite::Result<Option<&'a str>> {
    let value = ctx.get_raw(0);
    if value.data_type() == rusqlite::types::Type::Null {
        return Ok(None);
    }
    value.as_str().map(Some).map_err(|error| {
        let kind = value.data_type();
        rusqlite::Error::UserFunctionError(
            format!("a codec column is {kind}, not text: {error}").into(),
        )
    })
}

/// The JSON text argument `index` of a column function, parsed.
fn json_argument(ctx: &Context<'_>, index: usize) -> rusqlite::Result<serde_json::Value> {
    let text: String = ctx.get(index)?;
    serde_json::from_str(&text).map_err(|error| rusqlite::Error::UserFunctionError(error.into()))
}

/// A codec error as the `SQLite` error of a user function.
pub fn user_error(error: autumn_harvest::error::HarvestError) -> rusqlite::Error {
    rusqlite::Error::UserFunctionError(Box::new(error))
}

/// The text of the failure of a codec function in a statement: a codec
/// failure, or a payload store failure of an offloading encode. `None` for
/// each other error.
///
/// `SQLite` reports the error of a function as a plain `SQLITE_ERROR`. Its
/// text is the text of the error of the function. So the text tells such a
/// failure apart: it starts as the text of a codec [`HarvestError`] or of
/// [`HarvestError::PayloadOffload`] does.
///
/// The Postgres worker fails a run whose local result does not encode, and
/// it fails the run on an upload failure of the offloader too. Both leave no
/// result of a body that ran. So a caller treats both alike.
///
/// [`HarvestError`]: autumn_harvest::error::HarvestError
/// [`HarvestError::PayloadOffload`]: autumn_harvest::error::HarvestError::PayloadOffload
#[must_use]
pub fn codec_failure(error: &crate::SqliteError) -> Option<&str> {
    use autumn_harvest::error::HarvestError;

    let crate::SqliteError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(text))) = error else {
        return None;
    };
    let codec = HarvestError::Codec(String::new()).to_string();
    // Both unknown codec errors start with this text.
    let unknown = HarvestError::UnknownPayloadCodec { id: String::new() }.to_string();
    let unknown = unknown.trim_end_matches([':', ' ']);
    let offload = HarvestError::PayloadOffload(String::new()).to_string();
    [codec.as_str(), unknown, offload.as_str()]
        .iter()
        .any(|prefix| text.starts_with(prefix))
        .then_some(text.as_str())
}

/// Does `text` hold the envelope key at any depth?
///
/// The serializer writes the key verbatim, because it holds no character
/// that JSON escapes. A string value that holds the key is a false alarm,
/// and it only costs the full path.
fn names_the_envelope_key(text: &str) -> bool {
    text.contains(QUOTED_ENVELOPE_KEY)
}

/// [`CODEC_ENVELOPE_KEY`](autumn_harvest::payload_codec::CODEC_ENVELOPE_KEY)
/// in quotes, as the serializer writes it.
pub const QUOTED_ENVELOPE_KEY: &str = "\"_harvest_codec_envelope\"";

/// Is the identity codec the one that encodes new writes?
fn writes_identity(codecs: &PayloadCodecs) -> bool {
    codecs
        .active_codec_id()
        .unwrap_or_else(|| codecs.default_codec_id())
        == "identity"
}

/// The encoded text of the event `text`, or `None` when it stays as it is.
///
/// The identity codec changes no event without an envelope shape. So that
/// case skips the parse, as `PayloadCodecs::encode_event_json` does.
fn encode(
    codecs: &PayloadCodecs,
    text: &str,
) -> autumn_harvest::error::HarvestResult<Option<String>> {
    if writes_identity(codecs) && !names_the_envelope_key(text) {
        return Ok(None);
    }
    let event: WorkflowEvent = serde_json::from_str(text)?;
    let encoded = codecs.encode_event_json(&event)?;
    String::from_utf8(encoded)
        .map(Some)
        .map_err(|error| autumn_harvest::error::HarvestError::Config(error.to_string()))
}

/// The decoded text of the stored event `text`, or `None` when it holds no
/// envelope.
fn decode(
    codecs: &PayloadCodecs,
    text: &str,
) -> autumn_harvest::error::HarvestResult<Option<String>> {
    if !names_the_envelope_key(text) {
        return Ok(None);
    }
    let event = codecs.decode_event(serde_json::from_str(text)?)?;
    Ok(Some(serde_json::to_string(&event)?))
}

/// The encoded text of the column value `text`, or `None` when it stays as
/// it is.
///
/// With column encoding off, only a value that names the envelope key can
/// change. So every other value skips the parse.
fn encode_column(
    codecs: &PayloadCodecs,
    text: &str,
) -> autumn_harvest::error::HarvestResult<Option<String>> {
    if !codecs.column_encoding() && !names_the_envelope_key(text) {
        return Ok(None);
    }
    let value: serde_json::Value = serde_json::from_str(text)?;
    Ok(Some(serde_json::to_string(&codecs.encode_column(&value)?)?))
}

/// The decoded text of the stored cell `text`, or `None` when it holds no
/// envelope.
fn decode_column(
    codecs: &PayloadCodecs,
    text: &str,
) -> autumn_harvest::error::HarvestResult<Option<String>> {
    if !names_the_envelope_key(text) {
        return Ok(None);
    }
    let value: serde_json::Value = serde_json::from_str(text)?;
    Ok(Some(serde_json::to_string(&codecs.decode_column(&value)?)?))
}

/// Decode the stored cell `text` of a codec column under `codecs`, with no
/// codec function.
///
/// An embedder connection has no codec function. Its replay load decodes
/// the run input here.
///
/// # Errors
///
/// Returns the error of the codec function when a codec cannot decode the
/// cell. Returns a JSON error when the text is not JSON.
pub fn decode_stored_column(codecs: &PayloadCodecs, text: &str) -> SqliteResult<serde_json::Value> {
    Ok(match decode_column(codecs, text).map_err(user_error)? {
        Some(decoded) => serde_json::from_str(&decoded)?,
        None => serde_json::from_str(text)?,
    })
}

/// Encode one codec-column value with the codec function of `conn`.
///
/// A write that builds its cell in Rust uses it, as the Postgres
/// `PayloadCodecs::encode_column` does. Column encoding off keeps the value,
/// except that an envelope shape goes in an identity envelope.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the codec
/// cannot encode the value.
pub fn encode_value(
    conn: &Connection,
    value: &serde_json::Value,
) -> SqliteResult<serde_json::Value> {
    let text: String = conn
        .prepare_cached("SELECT harvest_encode_column(?1)")?
        .query_row([value.to_string()], |row| row.get(0))?;
    Ok(serde_json::from_str(&text)?)
}

/// Whether the stored codec-column cell `stored` already holds `value`, as
/// the codec function of `conn` reads it.
///
/// The shared rule is `PayloadCodecs::stored_column_holds`, as on Postgres.
/// A write that keeps a matching cell needs no encode.
///
/// The inner `Err` holds the error text of a cell that does not decode.
///
/// # Errors
///
/// Returns a persistence error that is not an error of the codec function.
pub fn stored_cell_holds(
    conn: &Connection,
    stored: &serde_json::Value,
    value: &serde_json::Value,
) -> SqliteResult<Result<bool, String>> {
    let holds = conn
        .prepare_cached("SELECT harvest_column_holds(?1, ?2)")?
        .query_row([stored.to_string(), value.to_string()], |row| row.get(0));
    match holds {
        Ok(holds) => Ok(Ok(holds)),
        // The codec function reports its error as a plain `SQLITE_ERROR`.
        // The statement is fixed, so no other plain error comes from it.
        Err(rusqlite::Error::SqliteFailure(failure, message))
            if failure.code == rusqlite::ErrorCode::Unknown =>
        {
            Ok(Err(message.unwrap_or_else(|| failure.to_string())))
        }
        Err(error) => Err(error.into()),
    }
}

/// Decode one stored codec-column cell with the codec function of `conn`.
///
/// A cell with no envelope comes back as it is, so a row written in clear
/// still reads.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the codec
/// cannot decode the cell.
pub fn decode_value(
    conn: &Connection,
    cell: &serde_json::Value,
) -> SqliteResult<serde_json::Value> {
    if !names_the_envelope_key(&cell.to_string()) {
        return Ok(cell.clone());
    }
    let text: String = conn
        .prepare_cached("SELECT harvest_decode_column(?1)")?
        .query_row([cell.to_string()], |row| row.get(0))?;
    Ok(serde_json::from_str(&text)?)
}

/// [`decode_value`], with a cell that does not decode kept apart from a
/// persistence error.
///
/// The inner `Err` holds the error text of the codec function. A read that
/// lists many rows uses it, so one cell does not fail the whole read.
///
/// # Errors
///
/// Returns a persistence error that is not an error of the codec function.
pub fn try_decode_value(
    conn: &Connection,
    cell: &serde_json::Value,
) -> SqliteResult<Result<serde_json::Value, String>> {
    match decode_value(conn, cell) {
        Ok(value) => Ok(Ok(value)),
        // The codec function reports its error as a plain `SQLITE_ERROR`.
        // The statement is fixed, so no other plain error comes from it.
        Err(crate::SqliteError::Sqlite(rusqlite::Error::SqliteFailure(failure, message)))
            if failure.code == rusqlite::ErrorCode::Unknown =>
        {
            Ok(Err(message.unwrap_or_else(|| failure.to_string())))
        }
        Err(error) => Err(error),
    }
}

/// The stored text of start options: each payload key encoded by `conn`,
/// as the Postgres buffered starts store them.
///
/// # Errors
///
/// As [`encode_value`].
pub fn encode_start_options(conn: &Connection, options: serde_json::Value) -> SqliteResult<String> {
    let stored = autumn_harvest::payload_codec::map_start_option_payloads(options, |cell| {
        encode_value(conn, cell)
    })?;
    Ok(stored.to_string())
}

/// Undo [`encode_start_options`]. A key in clear passes through.
///
/// # Errors
///
/// As [`decode_value`]. A text that is not JSON is a JSON error.
pub fn decode_start_options(conn: &Connection, text: &str) -> SqliteResult<serde_json::Value> {
    autumn_harvest::payload_codec::map_start_option_payloads(serde_json::from_str(text)?, |cell| {
        decode_value(conn, cell)
    })
}

/// Decode each element of a stored payload array. An element in clear
/// passes through.
///
/// # Errors
///
/// As [`decode_value`]. A text that is not JSON is a JSON error.
pub fn decode_elements(conn: &Connection, text: &str) -> SqliteResult<serde_json::Value> {
    let stored: serde_json::Value = serde_json::from_str(text)?;
    autumn_harvest::payload_codec::map_column_elements(&stored, |item| decode_value(conn, item))
}

/// Decode the stored event `text` under `codecs`, with no codec function.
///
/// An embedder connection has no codec function. Its replay load decodes
/// each row here.
///
/// # Errors
///
/// Returns the error of the codec function when a codec cannot decode a
/// field. Returns a JSON error when the text is not an event.
pub fn decode_stored(codecs: &PayloadCodecs, text: &str) -> SqliteResult<WorkflowEvent> {
    Ok(match decode(codecs, text).map_err(user_error)? {
        Some(decoded) => serde_json::from_str(&decoded)?,
        None => serde_json::from_str(text)?,
    })
}

/// A test codec that adds [`PadCodec::PAD`] bytes to each payload.
///
/// A stored row is then larger than its plain JSON. The unit tests of the
/// stored byte measure use it.
#[cfg(test)]
#[derive(Debug)]
pub struct PadCodec;

#[cfg(test)]
impl PadCodec {
    /// The bytes that the codec adds to each payload.
    pub const PAD: usize = 1024;

    /// Codecs with this codec as the default.
    pub fn codecs() -> PayloadCodecs {
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(std::sync::Arc::new(Self));
        codecs
    }
}

#[cfg(test)]
impl autumn_harvest::payload_codec::PayloadCodec for PadCodec {
    fn codec_id(&self) -> &'static str {
        "pad"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        let mut bytes = raw.to_vec();
        bytes.extend(std::iter::repeat_n(b'#', Self::PAD));
        Ok(bytes)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        let len = encoded.len().checked_sub(Self::PAD).ok_or_else(|| {
            autumn_harvest::payload_codec::CodecError("a payload is shorter than its pad".into())
        })?;
        Ok(encoded[..len].to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_harvest::payload_codec::CODEC_ENVELOPE_KEY;

    #[test]
    fn the_quoted_key_is_the_envelope_key() {
        assert_eq!(QUOTED_ENVELOPE_KEY, format!("\"{CODEC_ENVELOPE_KEY}\""));
    }

    #[test]
    fn the_quoted_offload_key_is_the_offload_key() {
        use autumn_harvest::payload_store::OFFLOAD_ENVELOPE_KEY;
        assert_eq!(QUOTED_OFFLOAD_KEY, format!("\"{OFFLOAD_ENVELOPE_KEY}\""));
    }
}
