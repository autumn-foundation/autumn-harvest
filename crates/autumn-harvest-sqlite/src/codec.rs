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

use autumn_harvest::WorkflowEvent;
use autumn_harvest::payload_codec::PayloadCodecs;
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

/// Put `codecs` on `conn`. A second call replaces the codecs of the first.
///
/// `SQLITE_DIRECTONLY` keeps the functions out of triggers and views. So
/// only a statement of this crate can call them.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when `SQLite`
/// refuses a function.
pub fn install(conn: &Connection, codecs: PayloadCodecs) -> SqliteResult<()> {
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DIRECTONLY;
    let encoder = codecs.clone();
    conn.create_scalar_function(ENCODE_EVENT, 1, flags, move |ctx| {
        let text = event_text(ctx)?;
        encode(&encoder, text)
            .map(|encoded| encoded.unwrap_or_else(|| text.to_owned()))
            .map_err(user_error)
    })?;
    let decoder = codecs.clone();
    conn.create_scalar_function(DECODE_EVENT, 1, flags, move |ctx| {
        let text = event_text(ctx)?;
        decode(&decoder, text)
            .map(|decoded| decoded.unwrap_or_else(|| text.to_owned()))
            .map_err(user_error)
    })?;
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
    let column_decoder = codecs;
    conn.create_scalar_function(DECODE_COLUMN, 1, flags, move |ctx| {
        column_text(ctx)?
            .map(|text| {
                decode_column(&column_decoder, text)
                    .map(|decoded| decoded.unwrap_or_else(|| text.to_owned()))
                    .map_err(user_error)
            })
            .transpose()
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

/// A codec error as the `SQLite` error of a user function.
pub fn user_error(error: autumn_harvest::error::HarvestError) -> rusqlite::Error {
    rusqlite::Error::UserFunctionError(Box::new(error))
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
}
