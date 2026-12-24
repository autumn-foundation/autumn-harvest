//! Interfaces for transforming event payloads before they are persisted.
//!
//! **Why does this exist?**
//! By default, harvest workflow inputs, outputs, and parameters are stored in the database
//! as plain JSON. If a workflow processes sensitive data (like PII, secrets, or financial data),
//! storing it in plain text is a security risk. A payload codec is a hook that transforms
//! these JSON values *before* they hit the database, typically by encryption or compression.
//! It reverses the transform when they are read back.
//!
//! ## Examples
//!
//! Implementing a simple rot13 "encryption" codec:
//!
//! ```rust
//! use autumn_harvest::payload_codec::{PayloadCodec, CodecError};
//!
//! struct Rot13Codec;
//!
//! impl PayloadCodec for Rot13Codec {
//!     fn codec_id(&self) -> &'static str { "rot13" }
//!     fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
//!         Ok(raw.iter().map(|&b| if b.is_ascii_alphabetic() {
//!             let base = if b.is_ascii_lowercase() { b'a' } else { b'A' };
//!             (b - base + 13) % 26 + base
//!         } else { b }).collect())
//!     }
//!     fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
//!         // rot13 is its own inverse
//!         self.encode(encoded)
//!     }
//! }
//! ```

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use base64::Engine as _;
use serde_json::Value;

use crate::error::{HarvestError, HarvestResult};

/// Discriminator key marking a codec envelope (issue #608).
///
/// Public for the same reason as its offload sibling
/// [`crate::payload_store::OFFLOAD_ENVELOPE_KEY`]. A consumer can *detect* an
/// undecoded payload on the raw JSON without a codec registry, and without a
/// hardcoded key that drifts from this definition. One such consumer is the
/// replay-drift gate's fixture guard (issue #798). It refuses a bundle it
/// cannot decode.
pub const CODEC_ENVELOPE_KEY: &str = "_harvest_codec_envelope";

/// Marker key for a payload field the read path could not decode (issue #608).
///
/// Sibling discriminator of [`CODEC_ENVELOPE_KEY`],
/// `_harvest_offload_envelope` (issue #524), and `_harvest_erased`
/// (issue #495).
pub const UNDECODABLE_MARKER_KEY: &str = "_harvest_undecodable";

/// Envelope key carrying the **codec key id** a payload was encoded under
/// (issue #948).
///
/// Optional by design. An envelope written before key rotation existed
/// carries no `kid` at all. Neither does one written while the
/// [`CODEC_LEGACY_KEY_ID`] key is active — that is the canonical spelling of
/// the same thing. An absent `kid` **is** [`CODEC_LEGACY_KEY_ID`]. The two
/// forms are one key id, not two.
///
/// Before issue #1253, an un-rotated deployment's *encoded* envelope bytes
/// were byte-identical to pre-#948. That still holds: a real (non-identity)
/// codec's write always stays flat, version 1 or 2. It is never the
/// [`PayloadCodecs::encode_payload`] escape case — encrypting a coincidental
/// collision already changes its bytes, so there is nothing to escape.
///
/// Only the identity codec's collision-escape case nests — see
/// [`CODEC_ENVELOPE_VERSION_NESTED`]. An identity-codec deployment otherwise
/// stores the field verbatim, with no envelope, exactly as before.
///
/// The key id rides *inside* the codec envelope, which is already opaque
/// payload content. Rotation adds no `WorkflowEvent` variant, and does not
/// touch the adjacently-tagged event JSON contract.
pub const CODEC_ENVELOPE_KID_KEY: &str = "kid";

/// Discriminator value of a **legacy** (pre-#948) codec envelope: exactly three
/// keys, no [`CODEC_ENVELOPE_KID_KEY`].
///
/// Every envelope written before key rotation carries this. So does every
/// envelope written while [`CODEC_LEGACY_KEY_ID`] is the active key. So an
/// un-rotated deployment's stored bytes stay byte-identical to pre-#948.
pub const CODEC_ENVELOPE_VERSION_LEGACY: i64 = 1;

/// Discriminator value of a **keyed** flat codec envelope (issue #948): exactly
/// four keys, the fourth a valid [`CODEC_ENVELOPE_KID_KEY`].
///
/// **Still the current shape for every keyed write**, unchanged by issue
/// #1253. [`PayloadCodecs::encode_payload`]'s doc explains why: this shape
/// is already fleet-gated, and moving a keyed write to
/// [`CODEC_ENVELOPE_VERSION_NESTED`] instead would open a rollout hazard
/// nothing gates.
///
/// A distinct version rather than a fourth key under
/// [`CODEC_ENVELOPE_VERSION_LEGACY`], because reusing version `1` would
/// retroactively reinterpret data. Pre-#948, `{"_harvest_codec_envelope": 1,
/// "codec_id": ..., "data": ..., "kid": ...}` was **not** an envelope, because
/// the parser required exactly three keys. So on an identity deployment, such
/// a value could legitimately be stored *business plaintext*. Widening version
/// `1` to accept it would turn that plaintext into a decode target. Strict
/// reads would fail with `UnknownCodecKey` where they used to pass through.
/// With a matching key registered, the sweep would decode and rewrite data
/// that was never ciphertext. Version `2` is a shape no prior release could
/// write or accept, so nothing already stored is reinterpreted.
///
/// It did not close the hazard going forward, however. A *new* business
/// value shaped exactly like this one collided too: four keys, integer `2`
/// under the discriminator, a `kid` passing [`validate_key_id`].
///
/// That is issue #1253. The fix is [`CODEC_ENVELOPE_VERSION_NESTED`], not a
/// version `3` flat shape. Bumping the version again only relocates the same
/// collision.
pub const CODEC_ENVELOPE_VERSION_KEYED: i64 = 2;

/// Discriminator shape of the **current** codec envelope (issue #1253).
///
/// The payload-bearing field's *only* top-level key is
/// [`CODEC_ENVELOPE_KEY`]. Its value is an object carrying `codec_id`, an
/// optional [`CODEC_ENVELOPE_KID_KEY`], and `data`.
///
/// Nesting, not another version integer, is the fix. A flat envelope's
/// "envelope-ness" depends on an exact combination of sibling keys, types,
/// and key count. That is a shape business data can coincidentally match.
/// Every version bump so far has re-created that hazard one shape later —
/// see [`CODEC_ENVELOPE_VERSION_KEYED`]'s doc. A nested envelope's
/// "envelope-ness" depends on one fact: is [`CODEC_ENVELOPE_KEY`] the
/// object's only key. That is the same convention this module's own
/// [`UNDECODABLE_MARKER_KEY`] marker already uses safely —
/// [`undecodable_marker`] nests under it the same way.
///
/// [`PayloadCodecs::encode_payload`] also refuses to let this remain merely
/// improbable. It escapes any payload already shaped like a recognized
/// envelope, nested or legacy flat, into a nested envelope before storing
/// it. So nothing this method writes going forward can ever collide — by
/// construction, not by improbability.
///
/// See [`PayloadCodecs::encode_payload`]'s doc for the escape mechanism.
/// Its doc also names two residual gaps: a mixed-binary rollout window, and
/// history already on disk before this shape existed at all.
///
/// Not stored inside the envelope itself — the nesting alone disambiguates,
/// so there is no integer here to collide with. Unlike
/// [`CODEC_ENVELOPE_VERSION_KEYED`], nothing advertises fleet-wide readiness
/// to *read* this shape: only [`PayloadCodecs::encode_payload`]'s
/// collision-escape case ever writes it, and that path is not fleet-gated.
/// See that method's doc for why.
pub const CODEC_ENVELOPE_VERSION_NESTED: i64 = 3;

/// The designated key id for envelopes that carry no explicit
/// [`CODEC_ENVELOPE_KID_KEY`] (issue #948).
///
/// Every pre-rotation row in existence resolves here. An embedder that adopts
/// rotation registers its *current* codec under this id, and its stored
/// history keeps decoding unchanged. It can instead keep the codec registered
/// by `codec_id` via [`PayloadCodecs::register`], which is the kid-less
/// fallback.
pub const CODEC_LEGACY_KEY_ID: &str = "legacy";

/// Maximum length in bytes of a codec key id (issue #948).
///
/// Key ids are operator-chosen. They appear in stored envelopes, in the
/// `GET /admin/codec/rotation` census, and in the retirement gate's typed
/// error. So they are bounded and restricted to `[A-Za-z0-9._:-]`. See
/// [`PayloadCodecs::register_key`].
pub const MAX_CODEC_KEY_ID_BYTES: usize = 64;

/// `harvest_workers.labels` key a worker advertises its highest readable
/// codec envelope version under (issue #1244).
///
/// Written automatically by `workers::register_worker` /
/// `workers::heartbeat_worker`. It is never operator-configured, so an old
/// binary that has never heard of this label can never claim a version it
/// cannot read. Absence reads as [`CODEC_ENVELOPE_VERSION_LEGACY`] (`1`) — the
/// fail-closed default. `codec_rotation::activate_codec_key` refuses to
/// switch new writes to a keyed codec while any live worker's row is missing
/// this label or names a version below [`CODEC_ENVELOPE_VERSION_KEYED`].
/// Unaffected by issue #1253: a keyed write still emits the same flat,
/// four-key shape this label has always gated. See
/// [`PayloadCodecs::encode_payload`]'s doc for why the nested shape stays
/// ungated instead of raising this threshold.
pub const CODEC_ENVELOPE_CAPABILITY_LABEL: &str = "codec_envelope_version";

/// `harvest_workers.labels` key a worker advertises its registered codec key
/// ids under (issue #1244).
///
/// Envelope version alone proves a worker's *binary* can parse a version-2
/// envelope. It proves nothing about whether that worker's `PayloadCodecs`
/// has the *specific* key being activated registered.
///
/// An operator can deploy the new binary fleet-wide before pushing the new
/// key's material everywhere. A worker missing the key cannot decode a
/// payload written under it. So `codec_rotation::activate_codec_key` also
/// refuses while any live worker's row omits the target key id here.
///
/// Written automatically, refreshed on every heartbeat: never
/// operator-configured, mirroring [`CODEC_ENVELOPE_CAPABILITY_LABEL`].
/// Absence reads as "no keys registered" — the fail-closed default.
pub const CODEC_REGISTERED_KEY_IDS_LABEL: &str = "codec_registered_key_ids";

/// Merge this build's highest readable envelope version, and this process's
/// registered codec key ids, into a worker's `labels` JSON (issue #1244).
///
/// `labels` is otherwise entirely operator-chosen (issue #382). These are the
/// two keys the engine itself writes. Both always overwrite any prior
/// value — a worker cannot advertise a capability its own binary and
/// registry do not actually have.
///
/// Non-object `labels` is replaced with a fresh object, rather than silently
/// dropping the capability markers. [`crate::worker::WorkerRegistration`]
/// never actually produces a non-object value; its type does not rule one
/// out.
#[must_use]
pub fn advertise_codec_capability(labels: &Value, registered_key_ids: &[String]) -> Value {
    let mut merged = match labels {
        Value::Object(map) => Value::Object(map.clone()),
        _ => Value::Object(serde_json::Map::new()),
    };
    merged[CODEC_ENVELOPE_CAPABILITY_LABEL] = Value::from(CODEC_ENVELOPE_VERSION_KEYED);
    merged[CODEC_REGISTERED_KEY_IDS_LABEL] = Value::from(registered_key_ids.to_vec());
    merged
}

/// A worker's operator-set capability labels, read back for `requires` /
/// `capable_of` matching (issue #382), as string values only.
///
/// `harvest_workers.labels` now always carries the two engine-owned,
/// non-string entries [`advertise_codec_capability`] writes: an integer under
/// [`CODEC_ENVELOPE_CAPABILITY_LABEL`] and an array under
/// [`CODEC_REGISTERED_KEY_IDS_LABEL`]. A blanket
/// `serde_json::from_value::<HashMap<String, String>>` of the whole object
/// fails the instant either key is present. Every call site historically
/// swallowed that error with `.unwrap_or_default()`, silently discarding
/// every real operator label along with it, on every worker, on every call.
/// That turns `requires`-based routing fleet-wide into a no-op the moment a
/// worker advertises codec capabilities, which happens on every
/// registration and heartbeat.
///
/// This keeps only the string-valued entries instead of failing the whole
/// object. Operator labels keep matching exactly as before, and the two
/// engine-owned keys are simply invisible to capability matching -- neither
/// was ever an operator-settable capability.
#[must_use]
pub fn string_valued_labels(labels: &Value) -> std::collections::HashMap<String, String> {
    labels
        .as_object()
        .into_iter()
        .flat_map(serde_json::Map::iter)
        .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
        .collect()
}

/// Undecodable reason: the envelope names a codec that is not registered.
pub const UNDECODABLE_REASON_UNKNOWN_CODEC: &str = "unknown_codec";
/// Undecodable reason: the envelope names an unregistered codec **key id**.
///
/// Issue #948. Typically a key retired too early, or a reader that has not been
/// given the outgoing key during a rotation window.
pub const UNDECODABLE_REASON_UNKNOWN_KEY: &str = "unknown_key";
/// Undecodable reason: the envelope's `data` field is not valid base64.
pub const UNDECODABLE_REASON_INVALID_BASE64: &str = "invalid_base64";
/// Undecodable reason: the codec's `decode` returned an error (bad key,
/// corrupt ciphertext). The codec's own error text is deliberately **not**
/// embedded — it could carry key material.
pub const UNDECODABLE_REASON_CODEC_ERROR: &str = "codec_error";
/// Undecodable reason: the decoded plaintext bytes are not valid JSON.
pub const UNDECODABLE_REASON_INVALID_JSON: &str = "invalid_json";

/// Builds the typed graceful-degrade marker for a payload field the read
/// path could not decode (issue #608):
/// `{"_harvest_undecodable": {"codec_id": <id>, "reason": <reason>}}`.
///
/// `reason` is one of the bounded `UNDECODABLE_REASON_*` strings — the marker
/// never echoes ciphertext or codec error text.
#[must_use]
pub fn undecodable_marker(codec_id: &str, reason: &str) -> Value {
    serde_json::json!({
        UNDECODABLE_MARKER_KEY: {
            "codec_id": codec_id,
            "reason": reason,
        }
    })
}

/// Outcome of a tolerant read-path decode walk (issue #608).
///
/// Counts only — never payload content — so it is safe to thread into audit
/// records and logs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LossyDecodeOutcome {
    /// Number of codec envelopes successfully decoded in place.
    pub decoded: usize,
    /// Number of envelopes replaced with an [`UNDECODABLE_MARKER_KEY`] marker.
    pub failed: usize,
}

impl LossyDecodeOutcome {
    /// Whether the walk decoded or marked at least one envelope.
    // No arithmetic: `merged` saturates, so `decoded + failed` could overflow
    // after a saturated merge — keep the predicate addition-free.
    #[must_use]
    pub const fn touched(&self) -> bool {
        self.decoded > 0 || self.failed > 0
    }

    /// Saturating merge for multi-field / multi-row accumulation.
    #[must_use]
    pub const fn merged(self, other: Self) -> Self {
        Self {
            decoded: self.decoded.saturating_add(other.decoded),
            failed: self.failed.saturating_add(other.failed),
        }
    }
}

/// The parsed contents of a codec envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CodecEnvelopeParts<'a> {
    /// The `codec_id` the payload was encoded with.
    codec_id: &'a str,
    /// The explicit key id, or `None` for a kid-less (legacy) envelope. Use
    /// [`CodecEnvelopeParts::key_id`] to resolve `None` to
    /// [`CODEC_LEGACY_KEY_ID`].
    kid: Option<&'a str>,
    /// The base64 `data` field.
    encoded_b64: &'a str,
}

impl<'a> CodecEnvelopeParts<'a> {
    /// The envelope's effective key id: its explicit `kid`, or
    /// [`CODEC_LEGACY_KEY_ID`] when it carries none (issue #948).
    const fn key_id(&self) -> &'a str {
        match self.kid {
            Some(kid) => kid,
            None => CODEC_LEGACY_KEY_ID,
        }
    }
}

/// The exact codec-envelope shape check.
///
/// The strict (`decode_payload`) and lossy (`decode_value_lossy`) read paths
/// share it, so the two can never disagree about what an envelope is. Three
/// shapes qualify.
///
/// **Nested (issue #1253):** [`CODEC_ENVELOPE_VERSION_NESTED`]. The
/// payload-bearing field's only top-level key is [`CODEC_ENVELOPE_KEY`].
/// Its value is an object with string `codec_id`, string `data`, and either
/// nothing else or a [`CODEC_ENVELOPE_KID_KEY`] that satisfies
/// [`validate_key_id`]. [`PayloadCodecs::encode_payload`] writes this shape
/// only for its collision-escape case. See that method's doc for why a
/// genuinely rotated key still writes the flat shape below instead.
///
/// **Flat**, both still written today, both introduced by issue #948:
///
/// - [`CODEC_ENVELOPE_VERSION_LEGACY`] with **exactly three** keys —
///   `_harvest_codec_envelope`, string `codec_id`, string `data`. Written
///   whenever no key is genuinely active (the identity codec, or any
///   non-identity codec with rotation never configured).
/// - [`CODEC_ENVELOPE_VERSION_KEYED`] with **exactly four** — those three
///   plus a [`CODEC_ENVELOPE_KID_KEY`] that satisfies [`validate_key_id`].
///   Written whenever a non-legacy key is active.
///
/// Anything else is **not** an envelope. None of these qualify:
///
/// - an unknown discriminator value
/// - a legacy version carrying a `kid`
/// - a keyed version without one
/// - a non-string or malformed `kid`
/// - a nested object with the wrong key count
///
/// That preserves the pre-#948 strictness against near-envelopes — offload
/// envelopes, erase tombstones, business data carrying its own `codec_id`
/// field.
///
/// # Why nesting, and not a version 3 flat shape
///
/// Issue #1253: business data shaped *exactly* like a legacy flat envelope
/// is structurally indistinguishable from a real one. Three or four keys,
/// the right discriminator, a `kid` passing [`validate_key_id`] — that is
/// all it takes. A pre-#948 reader that rejected the shape outright could
/// have stored such data as plaintext.
///
/// Bumping the version only relocates the collision. Issue #948 did once
/// already, and a hypothetical version 3 flat shape would do it again.
/// Whichever shape a reader newly recognises, data coincidentally matching
/// it stops being plaintext the moment that reader ships.
///
/// A nested envelope's "envelope-ness" depends on one fact instead of an
/// exact key combination: is [`CODEC_ENVELOPE_KEY`] the object's *only* key.
/// [`PayloadCodecs::encode_payload`] makes that fact true by construction
/// rather than by improbability, for every value it writes from here on. It
/// escapes any payload already shaped like a recognized envelope, nested or
/// legacy flat, before it is ever stored — see that method's doc.
///
/// **This construction guarantee is about future writes, not present
/// history.** Recognizing the nested shape at all is itself a new
/// discriminator added to an already-populated log. It carries the same
/// category of risk the flat shapes always have.
///
/// A row written before this fix shipped — by identity, with no escape
/// guard yet to apply — can happen to already match
/// `{"_harvest_codec_envelope": {"codec_id": ..., "data": ...}}`. Such a row
/// reads as ciphertext now, exactly like the flat-shape collision this
/// issue reports.
///
/// That is not a new class of danger. Every reserved marker in this crate
/// carries this same remote, accepted risk the moment it is introduced.
/// `_harvest_offload_envelope` and [`UNDECODABLE_MARKER_KEY`] were each new
/// markers over already-populated history once too.
///
/// It cannot be eliminated for rows already on disk without rewriting
/// stored history. `harvest_events` being append-only forbids that outside
/// the two sanctioned exceptions in `CLAUDE.md`. The legacy flat shapes
/// above carry the identical, pre-existing residual for the same reason.
///
/// **Third residual: the codec columns (issue #1979).** The engine decodes
/// `harvest_workflow_executions.input`/`output`/`memo` and similar columns
/// with [`PayloadCodecs::decode_column`]. A row written in clear, before
/// column encoding was on, never went through the escape guard. So a
/// coincidental collision there is read as an envelope, for the same reason
/// as on `harvest_events`. Rows written with column encoding on go through
/// [`PayloadCodecs::encode_payload`] and get the escape guard.
fn codec_envelope_parts(payload: &Value) -> Option<CodecEnvelopeParts<'_>> {
    let obj = payload.as_object()?;
    let marker = obj.get(CODEC_ENVELOPE_KEY)?;
    if let Some(nested) = marker.as_object() {
        return parse_nested_envelope(obj, nested);
    }
    parse_flat_envelope(obj, marker)
}

/// Parse the current nested shape ([`CODEC_ENVELOPE_VERSION_NESTED`]).
///
/// `obj` is the whole payload-bearing field; `nested` is the value already
/// resolved to sit under [`CODEC_ENVELOPE_KEY`]. Requires `obj` to have no
/// other top-level key. That is the entire structural guarantee this shape
/// is built on, so this checks it first and unconditionally.
fn parse_nested_envelope<'a>(
    obj: &'a serde_json::Map<String, Value>,
    nested: &'a serde_json::Map<String, Value>,
) -> Option<CodecEnvelopeParts<'a>> {
    if obj.len() != 1 {
        return None;
    }
    let codec_id = nested.get("codec_id").and_then(Value::as_str)?;
    let encoded_b64 = nested.get("data").and_then(Value::as_str)?;
    let kid = match nested.len() {
        2 => None,
        3 => {
            let kid = nested.get(CODEC_ENVELOPE_KID_KEY).and_then(Value::as_str)?;
            // See the matching comment in `parse_flat_envelope`: a
            // `kid` read back out of storage is untrusted input.
            if validate_key_id(kid).is_err() {
                return None;
            }
            Some(kid)
        }
        _ => return None,
    };
    Some(CodecEnvelopeParts {
        codec_id,
        kid,
        encoded_b64,
    })
}

/// Parse a flat shape ([`CODEC_ENVELOPE_VERSION_LEGACY`] or
/// [`CODEC_ENVELOPE_VERSION_KEYED`]) — issue #948's original envelope,
/// still written today for every non-escaping encode. See
/// [`PayloadCodecs::encode_payload`]'s doc for when nesting applies instead.
///
/// `marker` is the value already resolved to sit under [`CODEC_ENVELOPE_KEY`],
/// confirmed by the caller not to be an object (a nested envelope).
fn parse_flat_envelope<'a>(
    obj: &'a serde_json::Map<String, Value>,
    marker: &Value,
) -> Option<CodecEnvelopeParts<'a>> {
    let version = marker.as_i64()?;
    let codec_id = obj.get("codec_id").and_then(Value::as_str)?;
    let encoded_b64 = obj.get("data").and_then(Value::as_str)?;
    let kid = match (version, obj.len()) {
        (CODEC_ENVELOPE_VERSION_LEGACY, 3) => None,
        (CODEC_ENVELOPE_VERSION_KEYED, 4) => {
            let kid = obj.get(CODEC_ENVELOPE_KID_KEY).and_then(Value::as_str)?;
            // A `kid` read back out of STORAGE is untrusted. On a deployment
            // with no non-identity codec, `encode_payload` stores caller input
            // verbatim. So a workflow can start with an input that is literally
            // envelope-shaped and carries an arbitrary `kid`. Without this
            // check, that `kid` lands in the rotation census as an
            // attacker-chosen, unbounded JSON object key. It keeps
            // `rows_remaining` permanently non-zero, which denies the
            // retirement procedure. It also streams unbounded untrusted text
            // into the sweep's logs. `register_key` applies the same rule on
            // the way in, so a genuinely-written envelope always passes.
            if validate_key_id(kid).is_err() {
                return None;
            }
            Some(kid)
        }
        // Anything else -- version 1 with four keys, version 2 with three, an
        // unknown version -- is NOT an envelope, exactly as before.
        _ => return None,
    };
    Some(CodecEnvelopeParts {
        codec_id,
        kid,
        encoded_b64,
    })
}

/// The codec key id a payload field was encoded under (issue #948).
///
/// `None` when `payload` is not a codec envelope at all: plaintext, an
/// offload reference envelope, or an erase tombstone.
///
/// A kid-less envelope resolves to [`CODEC_LEGACY_KEY_ID`]. This is the one
/// place that applies the "absent `kid` means legacy" rule for external
/// callers. The re-encryption sweep and the retirement-gate census both read
/// key ids through here. They do not reach into the envelope themselves.
#[must_use]
pub fn codec_envelope_key_id(payload: &Value) -> Option<&str> {
    codec_envelope_parts(payload).map(|parts| parts.key_id())
}

/// `true` when `payload` is a codec envelope written by
/// [`PayloadCodecs::encode_event`].
///
/// Such a value is opaque: this process cannot read its real contents without
/// decoding it first. This delegates to the single authoritative shape check
/// ([`codec_envelope_parts`]) that the strict and lossy read paths share. So
/// a caller's "is this opaque?" question can never drift from what the
/// decoder itself recognises.
///
/// Its sibling for the offload half is
/// [`crate::payload_store::extract_offload_ref`]. A reader that derives
/// anything from a payload-bearing field on a RAW (undecoded) history uses
/// these two. They tell it whether it must run an inflate/decode pass before
/// its derivation is meaningful. One such reader is the DAG run graph's
/// issue #780 compensation-dispatch filter.
#[must_use]
pub fn is_codec_envelope(payload: &Value) -> bool {
    codec_envelope_parts(payload).is_some()
}

/// The start option keys that hold payload (issue #2043).
///
/// A buffered start stores each one in the column form. The rotation lists of
/// both backends name the same keys.
pub const START_OPTION_PAYLOAD_KEYS: [&str; 2] = ["context_headers", "memo"];

/// Replace each payload key of stored start options with `cell(value)`
/// (issue #2043).
///
/// A key that is absent or `null` stays as it is. Each backend passes its
/// own column encode or decode, so both apply one rule.
///
/// # Errors
///
/// The first error of `cell`. The function never returns a partial result.
pub fn map_start_option_payloads<E>(
    mut options: Value,
    mut cell: impl FnMut(&Value) -> Result<Value, E>,
) -> Result<Value, E> {
    for key in START_OPTION_PAYLOAD_KEYS {
        if let Some(value) = options.get_mut(key)
            && !value.is_null()
        {
            *value = cell(value)?;
        }
    }
    Ok(options)
}

/// Replace each element of a buffered payload array with `cell(element)`
/// (issue #2043).
///
/// Each admission stores one envelope per element, so an append and an
/// element count need no key. A value that is not an array passes through.
///
/// # Errors
///
/// The first error of `cell`. The function never returns a partial result.
pub fn map_column_elements<E>(
    stored: &Value,
    cell: impl FnMut(&Value) -> Result<Value, E>,
) -> Result<Value, E> {
    let Some(items) = stored.as_array() else {
        return Ok(stored.clone());
    };
    items
        .iter()
        .map(cell)
        .collect::<Result<Vec<_>, E>>()
        .map(Value::Array)
}

/// True if `payload`, or anything nested inside it, is shaped like a
/// recognized codec envelope (issue #1253).
///
/// [`PayloadCodecs::encode_payload`]'s escape guard must close the collision
/// at every depth a lossy decoder can reach, not only the payload root.
/// [`PayloadCodecs::decode_value_lossy`] recurses into every object and
/// array looking for an envelope. This check mirrors that walk, so the two
/// can never disagree about what counts as a collision.
fn payload_or_a_descendant_is_a_codec_envelope(payload: &Value) -> bool {
    if is_codec_envelope(payload) {
        return true;
    }
    match payload {
        Value::Object(map) => map
            .values()
            .any(payload_or_a_descendant_is_a_codec_envelope),
        Value::Array(items) => items
            .iter()
            .any(payload_or_a_descendant_is_a_codec_envelope),
        _ => false,
    }
}

/// Whether JSON `text` holds [`CODEC_ENVELOPE_KEY`] as a quoted string.
///
/// [`PayloadCodecs::encode_event_json`] uses this as a conservative test for
/// an envelope shape. A `false` result proves that no object in `text` has
/// the key.
fn text_names_the_envelope_key(text: &[u8]) -> bool {
    static QUOTED_KEY: std::sync::LazyLock<memchr::memmem::Finder<'static>> =
        std::sync::LazyLock::new(|| {
            memchr::memmem::Finder::new(format!("\"{CODEC_ENVELOPE_KEY}\"").as_bytes()).into_owned()
        });
    QUOTED_KEY.find(text).is_some()
}

/// Wrap `value` in an identity envelope when it, or anything nested in it,
/// is shaped like a codec envelope (issue #1979). Returns `None` otherwise.
///
/// This is the [`PayloadCodecs::encode_payload`] escape case, for a write
/// that does not encode. The identity codec is always registered, so the
/// wrapper always decodes back to `value`.
fn escape_envelope_shape(value: &Value) -> HarvestResult<Option<Value>> {
    if !payload_or_a_descendant_is_a_codec_envelope(value) {
        return Ok(None);
    }
    let raw = serde_json::to_vec(value)?;
    Ok(Some(PayloadCodecs::envelope(
        "identity",
        CODEC_LEGACY_KEY_ID,
        &raw,
        true,
    )))
}

/// A trait for intercepting and transforming raw payload bytes.
///
/// The [`PayloadCodecs`] registry uses an implementation to encode fields,
/// such as inputs and outputs, before a database write. It decodes them after
/// a database read.
pub trait PayloadCodec: Send + Sync {
    /// Returns a unique identifier for this codec.
    ///
    /// This ID is stored alongside encoded data to ensure that the correct codec
    /// is used when decoding. It must be unique across all registered codecs.
    fn codec_id(&self) -> &'static str;
    /// Encode raw payload bytes for persistence.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError`] when encoding fails.
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError>;
    /// Decode persisted payload bytes back into raw bytes.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError`] when decoding fails.
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError>;
    /// The codec key id that this codec binds into its own output, if any
    /// (issue #1825).
    ///
    /// [`PayloadCodecs::register_key`] refuses a codec whose bound key id
    /// differs from the registry key id. Otherwise the census and the sweep
    /// track rows under a key id that does not name their key material.
    /// The default is `None`: the codec binds no key id.
    fn bound_key_id(&self) -> Option<&str> {
        None
    }
}

/// Represents an error that occurred during encoding or decoding.
///
/// This error is returned by implementations of the [`PayloadCodec`] trait when a transformation fails.
/// For example, if a decryption codec fails due to a bad key, it should return this error.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::payload_codec::CodecError;
///
/// let error = CodecError("decryption failed: bad key".to_string());
/// assert_eq!(error.to_string(), "payload codec error: decryption failed: bad key");
/// ```
#[derive(Debug, thiserror::Error)]
#[error("payload codec error: {0}")]
pub struct CodecError(pub String);

/// A pass-through codec that performs no transformation.
///
/// **Why does this exist?**
/// By default, the system uses the `IdentityCodec`. This ensures that payloads are written
/// to the database exactly as they are passed to the workflow APIs (as raw JSON). It also
/// provides a safe fallback when no other codec is explicitly configured.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::payload_codec::{PayloadCodec, IdentityCodec};
///
/// let codec = IdentityCodec;
/// assert_eq!(codec.codec_id(), "identity");
///
/// let raw_data = b"hello world";
/// let encoded = codec.encode(raw_data).unwrap();
/// assert_eq!(encoded, raw_data); // Identity changes nothing!
/// ```
#[derive(Debug, Default)]
pub struct IdentityCodec;

impl PayloadCodec for IdentityCodec {
    fn codec_id(&self) -> &'static str {
        "identity"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(raw.to_vec())
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.to_vec())
    }
}

/// A registry of available payload codecs and the configured default.
///
/// **Why does this exist?**
/// When decoding a payload, the system needs to know which codec to use. Because
/// a workflow's history might span a long period, it may contain payloads encoded
/// with different codecs (e.g., if you migrated from "encryption-v1" to "encryption-v2").
/// The `PayloadCodecs` struct holds all known codecs so it can dynamically look up
/// the right one based on the `codec_id` stored alongside the data.
///
/// The `default` codec is the one used for encoding *new* payloads.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::payload_codec::{PayloadCodecs, IdentityCodec};
/// use std::sync::Arc;
///
/// let mut codecs = PayloadCodecs::default();
/// // The default is automatically IdentityCodec.
/// // But you can change the default for encoding new payloads:
/// codecs.set_default(Arc::new(IdentityCodec));
/// ```
#[derive(Clone)]
pub struct PayloadCodecs {
    default: Arc<dyn PayloadCodec>,
    codecs: BTreeMap<&'static str, Arc<dyn PayloadCodec>>,
    /// Key-rotation state (issue #948), deliberately **shared** across clones.
    ///
    /// `PayloadCodecs` is cloned into the worker, the store call sites, and the
    /// management API at build time. If the active key id lived in the cloned
    /// value, a clone captured before a rotation would keep encrypting under
    /// the retired key. That lasts for the life of the process, which is the
    /// exact restart-ordering window AC2 forbids. Behind an `Arc<RwLock<_>>`
    /// every clone observes [`PayloadCodecs::set_active_key`] the instant it
    /// returns.
    keyed: Arc<RwLock<KeyRegistry>>,
    /// Lock-free mirror of "is the keyed registry non-empty?".
    ///
    /// `encode_payload` and `resolve_decoder` run per payload field per event on
    /// the hot write/read paths. The overwhelmingly common deployment has never
    /// registered a keyed codec at all. Consulting an atomic instead of taking
    /// the `RwLock` keeps that case free. Written only under the write lock, so
    /// it can never claim keys exist when they do not.
    any_keys: Arc<AtomicBool>,
    /// Whether writes encode the codec columns (issue #1979).
    ///
    /// Shared across clones, like `keyed`, so one switch reaches the worker,
    /// the client and the management API. See
    /// [`PayloadCodecs::set_column_encoding`].
    columns: Arc<AtomicBool>,
    /// Where each shard's column sweep stopped (issue #2054).
    ///
    /// Shared across clones: one cursor for each registry and shard id. Give
    /// each runtime its own registry. Do not share one registry, or its
    /// clones, across databases or schemas.
    #[cfg(feature = "db")]
    column_cursors: Arc<std::sync::Mutex<BTreeMap<i32, ColumnCursor>>>,
}

/// Where one shard's column cycle stopped (issue #1979).
///
/// It lives in this process only. A restart or a second worker starts a
/// cycle from the first column, which is safe: the census, not this
/// cursor, decides completion.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnCursor {
    /// The key id this cycle converts onto.
    pub(crate) active_key_id: String,
    /// Index into the codec column list.
    pub(crate) column: usize,
    /// The last primary key examined in that column.
    pub(crate) after: Option<uuid::Uuid>,
    /// Cells this cycle could not convert so far.
    pub(crate) unresolved: i64,
}

/// When the key set or the active key last changed (issue #1815).
///
/// `generation` counts the changes, so a change back to an earlier key set is
/// still a change. `changed_at` is the instant of the last change, taken under
/// the write lock that makes it. `None` until the first change.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KeyEpoch {
    /// How many times the key set or the active key changed.
    pub generation: u64,
    /// When the last change happened.
    pub changed_at: Option<std::time::Instant>,
}

/// The registered key ids, the active key id and the [`KeyEpoch`], read under
/// one lock (issue #1815).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyState {
    /// The registered key ids, sorted.
    pub registered: Vec<String>,
    /// The active key id.
    pub active: String,
    /// When the key set or the active key last changed.
    pub epoch: KeyEpoch,
}

/// The multi-key half of the codec registry (issue #948): every registered
/// keyed codec plus the single active key id used for new writes.
struct KeyRegistry {
    keys: BTreeMap<String, Arc<dyn PayloadCodec>>,
    /// Exactly one key id is active at a time. Defaults to
    /// [`CODEC_LEGACY_KEY_ID`], which is also the resolution target for every
    /// kid-less stored envelope.
    active: String,
    /// Count of live [`SweepKeyPin`] guards per key id (issue #1251).
    ///
    /// A re-encryption batch pins the key it is about to write rows onto for
    /// the whole batch. [`PayloadCodecs::retire_key_local`] refuses a key with
    /// a non-zero count here, under the same write lock that would otherwise
    /// let it race a batch's own commit. Several shards can pin the same key
    /// at once, so this counts rather than flags.
    sweep_pins: BTreeMap<String, u64>,
    /// When `keys` or `active` last changed (issue #1815).
    epoch: KeyEpoch,
}

impl KeyRegistry {
    /// Record a change to `keys` or `active`. Call it under the write lock.
    fn changed(&mut self) {
        self.epoch = KeyEpoch {
            generation: self.epoch.generation.saturating_add(1),
            changed_at: Some(std::time::Instant::now()),
        };
    }
}

impl Default for PayloadCodecs {
    fn default() -> Self {
        let identity: Arc<dyn PayloadCodec> = Arc::new(IdentityCodec);
        let mut codecs = BTreeMap::new();
        codecs.insert(identity.codec_id(), identity.clone());
        Self {
            default: identity,
            codecs,
            keyed: Arc::new(RwLock::new(KeyRegistry {
                keys: BTreeMap::new(),
                active: CODEC_LEGACY_KEY_ID.to_string(),
                sweep_pins: BTreeMap::new(),
                epoch: KeyEpoch::default(),
            })),
            any_keys: Arc::new(AtomicBool::new(false)),
            columns: Arc::new(AtomicBool::new(false)),
            #[cfg(feature = "db")]
            column_cursors: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
        }
    }
}

impl std::fmt::Debug for PayloadCodecs {
    /// Never prints codec state that could carry key material — only the
    /// registered identifiers, which are operator-chosen labels.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let keyed = self.keys_read();
        f.debug_struct("PayloadCodecs")
            .field("default_codec_id", &self.default.codec_id())
            .field("codec_ids", &self.codecs.keys().collect::<Vec<_>>())
            .field("key_ids", &keyed.keys.keys().collect::<Vec<_>>())
            .field("active_key_id", &keyed.active)
            .field("column_encoding", &self.column_encoding())
            // `finish_non_exhaustive`: the `keyed` field itself is deliberately
            // not printed, only the identifiers read out of it. It holds live
            // codec handles that may close over key material.
            .finish_non_exhaustive()
    }
}

/// Deserialize a wire event without serde's `Content` buffering.
///
/// `WorkflowEvent` is adjacently tagged. Without the `preserve_order` feature,
/// `serde_json::Map` iterates keys in sorted order, so `data` comes before `type`. Serde then buffers the whole
/// event in `Content` before it can pick a variant. This function feeds
/// `type` first, so serde reads `data` straight into the chosen variant.
///
/// Any other shape takes the plain `from_value` path, so every error message
/// stays the same. That covers a non-object root, a missing `type`, and extra
/// keys.
///
/// The caller lifts each payload out of `data` first. See
/// [`PayloadCodecs::decode_event_moving_payloads`].
fn event_from_wire(value: Value) -> Result<crate::event::WorkflowEvent, serde_json::Error> {
    use serde::de::IntoDeserializer;
    use serde::de::value::MapDeserializer;

    let Value::Object(mut map) = value else {
        return serde_json::from_value(value);
    };
    let tagged = map.get("type").is_some_and(Value::is_string)
        && map.keys().all(|key| key == "type" || key == "data");
    if !tagged {
        return serde_json::from_value(Value::Object(map));
    }
    let tag = map.remove("type").unwrap_or_default();
    let pairs = std::iter::once(("type", tag)).chain(map.remove("data").map(|data| ("data", data)));
    let de: MapDeserializer<'_, _, serde_json::Error> =
        MapDeserializer::new(pairs.map(|(key, value)| (key.into_deserializer(), value)));
    serde::Deserialize::deserialize(de)
}

/// The payloads that [`lift_payloads`] moved out, in
/// [`PAYLOAD_FIELD_KEYS`](crate::payload_store::PAYLOAD_FIELD_KEYS) order.
type LiftedPayloads = [Option<Value>; crate::payload_store::PAYLOAD_FIELD_KEYS.len()];

/// Move each non-null payload out of `event`, and leave `null` in its slot.
fn lift_payloads(event: &mut crate::event::WorkflowEvent) -> LiftedPayloads {
    use crate::event::PayloadSlot;
    let mut lifted = LiftedPayloads::default();
    for (payload, key) in lifted
        .iter_mut()
        .zip(crate::payload_store::PAYLOAD_FIELD_KEYS)
    {
        *payload = event.payload_slot(key).and_then(PayloadSlot::lift);
    }
    lifted
}

/// Whether a lifted payload has no `data` key to go to.
///
/// `fields` holds the `data` field for each key, in the same order as
/// `lifted`.
fn has_unplaced_payload(lifted: &LiftedPayloads, fields: &[Option<&mut Value>]) -> bool {
    lifted
        .iter()
        .zip(fields)
        .any(|(payload, field)| payload.is_some() && field.is_none())
}

/// Put each payload that [`lift_payloads`] moved out back into its slot.
fn restore_payloads(event: &mut crate::event::WorkflowEvent, lifted: LiftedPayloads) {
    for (payload, key) in lifted
        .into_iter()
        .zip(crate::payload_store::PAYLOAD_FIELD_KEYS)
    {
        if let (Some(payload), Some(slot)) = (payload, event.payload_slot(key)) {
            slot.fill(payload);
        }
    }
}

/// Validate an operator-supplied codec key id (issue #948).
///
/// Key ids are persisted inside stored envelopes. They are echoed in the
/// rotation census and the retirement gate's error. So they are bounded and
/// restricted to a conservative ASCII alphabet.
pub(crate) fn validate_key_id(key_id: &str) -> HarvestResult<()> {
    if key_id.is_empty() {
        return Err(HarvestError::Config(
            "codec key id must not be empty".to_string(),
        ));
    }
    if key_id.len() > MAX_CODEC_KEY_ID_BYTES {
        return Err(HarvestError::Config(format!(
            "codec key id {key_id:?} is {} bytes; the maximum is {MAX_CODEC_KEY_ID_BYTES}",
            key_id.len()
        )));
    }
    if !key_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return Err(HarvestError::Config(format!(
            "codec key id {key_id:?} must contain only ASCII alphanumerics and `-_.:`"
        )));
    }
    Ok(())
}

impl PayloadCodecs {
    /// Registers a codec so it can be used for decoding.
    ///
    /// The codec will only be used if an incoming payload is marked with its `codec_id`.
    /// Registering a codec does not make it the default for new payloads (use [`PayloadCodecs::set_default`] for that).
    pub fn register(&mut self, codec: Arc<dyn PayloadCodec>) {
        self.codecs.insert(codec.codec_id(), codec);
    }

    /// Sets the default codec used for encoding new payloads.
    ///
    /// The codec will also be implicitly registered for decoding.
    /// You should typically call this when starting up your Harvest worker
    /// or server to ensure all newly written payloads use this codec.
    pub fn set_default(&mut self, codec: Arc<dyn PayloadCodec>) {
        self.register(codec.clone());
        self.default = codec;
    }

    /// The id of the default codec, which encodes new payloads (issue #1815).
    #[must_use]
    pub fn default_codec_id(&self) -> &'static str {
        self.default.codec_id()
    }

    /// Every registered codec id, sorted (issue #1815).
    ///
    /// The default codec is always one of them. Keyed codecs are not. See
    /// [`PayloadCodecs::registered_key_ids`] for those.
    #[must_use]
    pub fn codec_ids(&self) -> Vec<&'static str> {
        self.codecs.keys().copied().collect()
    }

    // ── Key rotation (issue #948) ────────────────────────────────────────

    fn keys_read(&self) -> RwLockReadGuard<'_, KeyRegistry> {
        // A panic inside a codec while a guard is held must not brick payload
        // decoding for the rest of the process. Recover the inner state
        // instead of propagating the poison.
        self.keyed.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn keys_write(&self) -> RwLockWriteGuard<'_, KeyRegistry> {
        self.keyed.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Register a keyed codec under `key_id` (issue #948).
    ///
    /// [`PayloadCodecs::register`] is keyed by the codec's own `codec_id`. This
    /// one is keyed by **key material identity**. Rotation means two codecs
    /// that share a `codec_id` (`"aes-gcm"`) and differ only in the key they
    /// hold. So `codec_id` cannot distinguish them, and this registry
    /// deliberately does not consult it.
    ///
    /// The **first** key registered on an empty registry becomes the active
    /// key, so a single-key deployment needs no separate activation call. Use
    /// [`PayloadCodecs::set_active_key`] to rotate.
    ///
    /// **Registrations are immutable.** Re-registering an existing key id is
    /// refused, not silently replaced. A config reload might bind the same id
    /// to different key material. A replacement would then destroy the *only*
    /// decoder for every stored envelope bearing that `kid`. The sweep could
    /// not repair them. It classifies their unchanged key id as already active
    /// and skips them. Failing loudly at registration is the only recoverable
    /// outcome. To re-assert a configuration, build a fresh [`PayloadCodecs`].
    ///
    /// Takes `&self` because rotation state is shared across clones of the
    /// registry. A key may be added at runtime (a config reload), and every
    /// existing clone sees it.
    ///
    /// # Errors
    ///
    /// [`HarvestError::Config`] when `key_id` is empty, longer than
    /// [`MAX_CODEC_KEY_ID_BYTES`], contains anything outside ASCII
    /// alphanumerics and `-_.:`, or is **already registered**. The same
    /// error applies when the codec's [`PayloadCodec::bound_key_id`] is a
    /// different id and `key_id` is not [`CODEC_LEGACY_KEY_ID`].
    pub fn register_key(&self, key_id: &str, codec: Arc<dyn PayloadCodec>) -> HarvestResult<()> {
        validate_key_id(key_id)?;
        // The legacy id may hold any codec: kid-less history predates key ids.
        if let Some(bound) = codec.bound_key_id()
            && bound != key_id
            && key_id != CODEC_LEGACY_KEY_ID
        {
            return Err(HarvestError::Config(format!(
                "codec key id {key_id:?} does not match the key id {bound:?} that the codec \
                 binds into its output; register the codec under {bound:?}"
            )));
        }
        let mut guard = self.keys_write();
        if guard.keys.contains_key(key_id) {
            return Err(HarvestError::Config(format!(
                "codec key id {key_id:?} is already registered; key registrations are \
                 immutable because replacing one would destroy the only decoder for every \
                 stored envelope bearing that key id"
            )));
        }
        let first = guard.keys.is_empty();
        guard.keys.insert(key_id.to_string(), codec);
        if first {
            guard.active = key_id.to_string();
        }
        guard.changed();
        // Publish the mirror while STILL holding the write guard. Storing it
        // after `drop(guard)` leaves it unordered against the map mutation.
        // A concurrent `retire_key_local` that removed the last key can then
        // compute `false`, lose the race to this insert, and overwrite this
        // `true`. A non-empty registry then advertises itself as empty. That
        // makes `resolve_decoder` skip the keyed lookup, and encoding falls
        // back to the default codec. Under the lock, the two stores are
        // ordered by the same mutex that orders the map.
        self.any_keys.store(true, Ordering::Release);
        drop(guard);
        Ok(())
    }

    /// Make `key_id` the active key: **all** new writes encode under it from
    /// the moment this returns (issue #948, AC2).
    ///
    /// The rotation state is shared across every clone of this registry. So
    /// there is no restart-ordering window in which a clone taken before the
    /// flip keeps writing under the old key.
    ///
    /// # ⚠️ Rollout ordering: upgrade every reader before you activate
    ///
    /// Activating a **non-legacy** key switches new writes to envelope
    /// version 2 ([`CODEC_ENVELOPE_VERSION_KEYED`]), which carries a `kid`
    /// and so has four keys instead of three. A reader built before issue
    /// #948 recognises an envelope only as *exactly three keys with version
    /// 1*, and its decoder returns anything else **unchanged**:
    ///
    /// ```text
    /// let Some(parts) = codec_envelope_parts(payload) else { return Ok(payload.clone()) };
    /// ```
    ///
    /// So a pre-#948 worker does not reject a version-2 envelope loudly. It
    /// hands the raw `{_harvest_codec_envelope, codec_id, kid, data}` object
    /// to workflow code as if it were the payload. That is silent wrong
    /// data, not an error. This shape is unaffected by issue #1253: a keyed
    /// write still emits this exact flat form, never nested (see
    /// [`PayloadCodecs::encode_payload`]'s doc for why).
    ///
    /// Therefore: **deploy the version-2-capable binary to every reader in
    /// the fleet first, and only then activate a keyed codec.** While the
    /// legacy key is active, no `kid` is written and envelopes stay at
    /// version 1. So the upgrade itself is safe to roll out in any order. Only the
    /// *activation* must come last. This crate cannot enforce the
    /// ordering: it has no fleet-wide view of which binaries are running.
    ///
    /// # Errors
    ///
    /// [`HarvestError::Config`] when `key_id` is not registered. The active key
    /// is left unchanged — a rotation onto a key this process cannot encode
    /// with must fail loudly rather than half-apply.
    pub fn set_active_key(&self, key_id: &str) -> HarvestResult<()> {
        let mut guard = self.keys_write();
        if !guard.keys.contains_key(key_id) {
            return Err(HarvestError::Config(format!(
                "cannot activate unregistered codec key id {key_id:?}; register it with \
                 `PayloadCodecs::register_key` first"
            )));
        }
        if guard.active != key_id {
            guard.active = key_id.to_string();
            guard.changed();
        }
        drop(guard);
        Ok(())
    }

    /// The key id new writes are currently encoded under (issue #948).
    ///
    /// [`CODEC_LEGACY_KEY_ID`] when no keyed codec is registered, which is also
    /// the key id every kid-less stored envelope resolves to.
    #[must_use]
    pub fn active_key_id(&self) -> String {
        self.keys_read().active.clone()
    }

    /// Every registered key id, sorted (issue #948).
    #[must_use]
    pub fn registered_key_ids(&self) -> Vec<String> {
        self.keys_read().keys.keys().cloned().collect()
    }

    /// The registered key ids, sorted, and the active key id, read under one
    /// lock (issue #1815).
    ///
    /// `register_key` changes both under one write lock. Two separate reads can
    /// see the old key set with the new active key, a pair that never existed.
    #[must_use]
    pub fn key_ids(&self) -> (Vec<String>, String) {
        let state = self.key_state();
        (state.registered, state.active)
    }

    /// [`Self::key_ids`] with the [`KeyEpoch`] of the last change, read under
    /// the same lock (issue #1815).
    #[must_use]
    pub fn key_state(&self) -> KeyState {
        let guard = self.keys_read();
        KeyState {
            registered: guard.keys.keys().cloned().collect(),
            active: guard.active.clone(),
            epoch: guard.epoch,
        }
    }

    /// Whether any keyed codec is registered (issue #948).
    ///
    /// `false` on every deployment that has not adopted rotation, which is what
    /// lets the re-encryption sweep return without touching a connection.
    #[must_use]
    pub fn has_keyed_codecs(&self) -> bool {
        self.any_keys.load(Ordering::Acquire)
    }

    /// The codec registered under `key_id`, if any (issue #948).
    #[must_use]
    pub fn codec_for_key(&self, key_id: &str) -> Option<Arc<dyn PayloadCodec>> {
        self.keys_read().keys.get(key_id).map(Arc::clone)
    }

    /// Pin `key_id` so it cannot be retired while the returned guard lives
    /// (issue #1251).
    ///
    /// A re-encryption batch resolves its target key once and writes every row
    /// of the batch under that exact id (see
    /// [`crate::codec_rotation::reencrypt_event_payload_fields_under`]). Without
    /// a pin, a second rotation can move the active key away from the batch's
    /// target *while the batch is still running*.
    /// [`PayloadCodecs::retire_key_local`] can then drop that target. Its own
    /// census reads zero rows, because the batch has not committed yet. The
    /// next row the batch writes then lands under a key that no longer has a
    /// decoder anywhere: silent, permanent data loss.
    ///
    /// Call this once per batch, right after resolving the target key id, and
    /// hold the guard for the whole batch. Retirement then fails closed
    /// instead of racing: see [`PayloadCodecs::retire_key_local`].
    ///
    /// Several batches — one per shard, say — may pin the same key id at once;
    /// the pin is a count, not a flag.
    ///
    /// This is `#[doc(hidden)] pub` rather than `pub(crate)`. The
    /// batch-oriented public sweep entry point calls this internally. But
    /// the race this guards is exercised directly by an integration test
    /// outside this crate. Not part of the semver-stable surface.
    #[doc(hidden)]
    #[must_use = "dropping the guard immediately un-pins the key"]
    pub fn pin_key_for_sweep(&self, key_id: &str) -> SweepKeyPin {
        let mut guard = self.keys_write();
        *guard.sweep_pins.entry(key_id.to_string()).or_insert(0) += 1;
        drop(guard);
        SweepKeyPin {
            codecs: self.clone(),
            key_id: key_id.to_string(),
        }
    }

    /// Release one pin taken by [`PayloadCodecs::pin_key_for_sweep`].
    ///
    /// Only [`SweepKeyPin::drop`] calls this. A pin therefore always
    /// releases, even when its batch returns early on an error. An unpin
    /// lost to a failed batch would block that key's retirement forever.
    fn unpin_key_for_sweep(&self, key_id: &str) {
        let mut guard = self.keys_write();
        if let Some(count) = guard.sweep_pins.get_mut(key_id) {
            *count -= 1;
            if *count == 0 {
                guard.sweep_pins.remove(key_id);
            }
        }
        drop(guard);
    }

    /// Whether an in-flight sweep batch currently holds a pin on `key_id`
    /// (issue #1251). See [`PayloadCodecs::pin_key_for_sweep`].
    ///
    /// `#[doc(hidden)] pub` for the same reason as `pin_key_for_sweep`: an
    /// integration test outside this crate asserts on it directly.
    #[doc(hidden)]
    #[must_use]
    pub fn is_pinned_by_sweep(&self, key_id: &str) -> bool {
        self.keys_read().sweep_pins.contains_key(key_id)
    }

    /// Drop `key_id` from this process's in-memory registry (issue #948).
    ///
    /// This is the **local** half of retirement and carries no storage
    /// guarantee of its own. The gate that proves no stored row still depends
    /// on the key lives in [`crate::codec_rotation`]. Call that instead, unless
    /// you have independently established the same fact.
    ///
    /// # Errors
    ///
    /// [`HarvestError::Config`] when `key_id` is the active key. Retiring the
    /// key new writes are being encoded under would immediately produce
    /// undecodable history. The same error applies when a sweep batch holds
    /// a pin on it (issue #1251; see [`PayloadCodecs::pin_key_for_sweep`]).
    pub fn retire_key_local(&self, key_id: &str) -> HarvestResult<()> {
        let mut guard = self.keys_write();
        if guard.sweep_pins.contains_key(key_id) {
            return Err(HarvestError::Config(format!(
                "codec key id {key_id:?} is pinned by an in-flight re-encryption sweep batch \
                 and cannot be retired yet; retry once the batch completes"
            )));
        }
        if guard.active == key_id {
            return Err(HarvestError::Config(format!(
                "codec key id {key_id:?} is the active key and cannot be retired; \
                 activate a different key first"
            )));
        }
        // Issue #1815: a key that is not registered leaves the cohort as it
        // was, so the epoch stays.
        if guard.keys.remove(key_id).is_some() {
            guard.changed();
        }
        let any_left = !guard.keys.is_empty();
        // Under the guard, for the reason spelled out in `register_key`. The
        // mirror and the map must be mutated inside the same critical section.
        // Otherwise this store can undo a concurrent registration.
        self.any_keys.store(any_left, Ordering::Release);
        drop(guard);
        Ok(())
    }

    /// The `(key_id, codec)` pair new writes encode under.
    ///
    /// Falls back to the [`PayloadCodecs::set_default`] codec under
    /// [`CODEC_LEGACY_KEY_ID`] when no keyed codec is registered. So a
    /// pre-rotation deployment behaves exactly as it did before issue #948.
    fn active_codec(&self) -> (Option<String>, Arc<dyn PayloadCodec>) {
        if !self.has_keyed_codecs() {
            // The un-rotated path: no lock, no allocation. `None` means the
            // legacy key id, which is exactly the envelope form that omits
            // `kid`.
            return (None, Arc::clone(&self.default));
        }
        let guard = self.keys_read();
        if let Some(codec) = guard.keys.get(&guard.active) {
            let key_id = (guard.active != CODEC_LEGACY_KEY_ID).then(|| guard.active.clone());
            return (key_id, Arc::clone(codec));
        }
        drop(guard);
        (None, Arc::clone(&self.default))
    }

    /// The `codec_id` of the codec new writes would encode under, or `None`
    /// when no keyed codec is registered.
    ///
    /// A single lock acquisition and no allocation — the sweep's
    /// "would activating this key decrypt history?" guard calls it per batch.
    #[must_use]
    pub fn active_codec_id(&self) -> Option<&'static str> {
        if !self.has_keyed_codecs() {
            return None;
        }
        let guard = self.keys_read();
        guard.keys.get(&guard.active).map(|codec| codec.codec_id())
    }

    /// Resolve the codec that can decode an envelope's `(codec_id, kid)` pair.
    ///
    /// Resolution order:
    ///
    /// - An envelope naming an explicit `kid` resolves **only** through the
    ///   keyed registry, by exact key id. It deliberately does not fall back to
    ///   the `codec_id` map. Two keys share a `codec_id` during a rotation. So
    ///   that fallback would decode with the wrong key material, and produce
    ///   garbage instead of a clean failure.
    /// - A **kid-less** envelope resolves to the [`CODEC_LEGACY_KEY_ID`] entry
    ///   *only when that entry's own `codec_id` matches the envelope's*.
    ///   Otherwise it resolves through the pre-#948 `codec_id` map. So a
    ///   deployment that uses today's [`PayloadCodecs::register`] /
    ///   [`PayloadCodecs::set_default`] API keeps decoding its own history
    ///   verbatim after it adopts rotation.
    ///
    /// That `codec_id` match on the legacy entry is load-bearing. Kid-less
    /// history can span *several* codec ids — an embedder who migrated
    /// `"aes-v1"` to `"aes-v2"` before rotation existed has both in the
    /// `codec_id` map. If the legacy keyed entry won unconditionally, every one
    /// of those rows would decode with whichever codec happened to be
    /// registered under `legacy`. That is the wrong algorithm and the wrong
    /// key. An unauthenticated codec can return plausible-but-wrong bytes
    /// instead of failing. The sweep would then re-encrypt that garbage under
    /// the active key, which silently and permanently destroys the payload.
    fn resolve_decoder(&self, parts: &CodecEnvelopeParts<'_>) -> Option<Arc<dyn PayloadCodec>> {
        // Bind and release the guard before touching `self.codecs`, so the
        // rotation lock is never held across the fallback lookup.
        let keyed = if self.has_keyed_codecs() {
            let guard = self.keys_read();
            guard.keys.get(parts.key_id()).map(Arc::clone)
        } else {
            None
        };
        let Some(codec) = keyed else {
            // No keyed entry for this key id. A kid-less envelope may still
            // resolve through the pre-#948 map.
            return if parts.kid.is_none() {
                self.codecs.get(parts.codec_id).map(Arc::clone)
            } else {
                None
            };
        };
        if codec.codec_id() == parts.codec_id {
            return Some(codec);
        }
        if parts.kid.is_some() {
            // An EXPLICIT kid resolved to a registered key, but the envelope
            // names a different algorithm than that key is registered with. It
            // is malformed -- corrupted, imported from elsewhere, or crafted --
            // and there is no safe reading of it. Decoding under the key's own
            // codec anyway is the exact hazard this function's doc names. An
            // unauthenticated codec returns plausible-but-wrong bytes instead
            // of failing. The sweep then re-encrypts that garbage under the
            // active key, which destroys the payload permanently.
            //
            // Falling back to the codec_id map would be just as wrong. The
            // envelope named a KEY. Resolving it through a codec unrelated to
            // that key is the confusion being rejected. Fail cleanly, so
            // strict decode raises `UnknownCodecKey` and lossy decode leaves a
            // bounded marker.
            return None;
        }
        // Kid-less, and the legacy entry is for a DIFFERENT codec than this
        // envelope names. Defer to the codec_id map, which knows the right one.
        self.codecs.get(parts.codec_id).map(Arc::clone)
    }

    /// Encode payload-bearing fields inside an event into codec envelopes.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError`] if event serialization or codec encoding fails.
    pub fn encode_event(&self, event: &crate::event::WorkflowEvent) -> HarvestResult<Value> {
        // A clone copies each payload tree in key order. It is cheaper than
        // the serde copy, which inserts each key with a search (issue #2499).
        // The owned path adds no copy of its own, so this clone is the only
        // copy, as the serde copy was.
        self.encode_event_owned(event.clone())
    }

    /// [`Self::encode_event`], taking the event by value (issue #2499).
    ///
    /// Each payload tree moves into the stored `Value`, so no tree is copied.
    /// Use this when the caller does not need the event after the encode.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError`] if event serialization or codec encoding
    /// fails. An error drops the event.
    pub fn encode_event_owned(&self, event: crate::event::WorkflowEvent) -> HarvestResult<Value> {
        Ok(self.encode_event_moving_payloads(event)?.0)
    }

    /// The JSON text of [`Self::encode_event`], from a borrowed event (issue
    /// #2804).
    ///
    /// The append path binds this text as `jsonb`. The event stays with the
    /// caller, so a `Value` result must copy each payload tree. Text needs
    /// no copy.
    ///
    /// The fast path writes `event` straight to text. It runs only when the
    /// encode cannot change the event: the active codec is the identity
    /// codec, and no node is shaped like an envelope.
    ///
    /// The text proves the second condition. Each envelope shape needs an
    /// object key equal to [`CODEC_ENVELOPE_KEY`]. The serializer writes
    /// that key verbatim, because it holds no character that JSON escapes.
    /// So text without the quoted key holds no envelope shape at any depth.
    /// A string value that holds the key is a false alarm, and it only
    /// costs the slow path.
    ///
    /// The slow path writes the text of [`Self::encode_event`]. Both paths
    /// give the same JSON value.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError`] if event serialization or codec encoding
    /// fails.
    pub fn encode_event_json(&self, event: &crate::event::WorkflowEvent) -> HarvestResult<Vec<u8>> {
        Ok(self.encode_event_json_tracked(event)?.0)
    }

    /// [`Self::encode_event_json`], plus `true` when the slow path ran.
    fn encode_event_json_tracked(
        &self,
        event: &crate::event::WorkflowEvent,
    ) -> HarvestResult<(Vec<u8>, bool)> {
        if self.active_codec().1.codec_id() == "identity" {
            let text = serde_json::to_vec(event)?;
            if !text_names_the_envelope_key(&text) {
                return Ok((text, false));
            }
        }
        let value = self.encode_event(event)?;
        Ok((serde_json::to_vec(&value)?, true))
    }

    /// [`Self::encode_event_owned`], plus `true` when the slow path ran.
    ///
    /// This lifts each non-null payload out of its slot. Serde then writes a
    /// small event, with `null` in each lifted field. The loop then encodes
    /// each payload and moves it into its `data` key.
    ///
    /// The loop visits each [`PAYLOAD_FIELD_KEYS`] key in `data`, in that
    /// order, as `transform_event_data` does. So a payload key with no slot
    /// is still encoded. Serde copies that payload, so a missed slot costs a
    /// copy, not data.
    ///
    /// A lifted payload with no `data` key has no place to go. A check finds
    /// this case before any encode. The slow path then puts each payload back
    /// and encodes the whole event.
    ///
    /// [`PAYLOAD_FIELD_KEYS`]: crate::payload_store::PAYLOAD_FIELD_KEYS
    fn encode_event_moving_payloads(
        &self,
        mut event: crate::event::WorkflowEvent,
    ) -> HarvestResult<(Value, bool)> {
        use crate::payload_store::PAYLOAD_FIELD_KEYS;

        let mut lifted = lift_payloads(&mut event);
        let mut value = serde_json::to_value(&event)?;
        let mut fields: [Option<&mut Value>; PAYLOAD_FIELD_KEYS.len()] = Default::default();
        if let Some(Value::Object(data)) = value.get_mut("data") {
            for (key, field) in data.iter_mut() {
                if let Some(i) = PAYLOAD_FIELD_KEYS.iter().position(|k| *k == key) {
                    fields[i] = Some(field);
                }
            }
        }
        if has_unplaced_payload(&lifted, &fields) {
            return Ok((self.encode_lifted_slowly(event, lifted)?, true));
        }
        for (payload, field) in lifted.iter_mut().zip(fields) {
            let Some(field) = field else {
                continue;
            };
            let payload = payload.take().unwrap_or_else(|| std::mem::take(field));
            *field = self.encode_payload_owned(payload)?;
        }
        Ok((value, false))
    }

    /// Put each lifted payload back, then encode the whole event.
    fn encode_lifted_slowly(
        &self,
        mut event: crate::event::WorkflowEvent,
        lifted: LiftedPayloads,
    ) -> HarvestResult<Value> {
        restore_payloads(&mut event, lifted);
        let mut value = serde_json::to_value(&event)?;
        self.transform_event_data(&mut value)?;
        Ok(value)
    }

    /// Decode codec envelopes in a serialized event back to raw JSON payloads.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError`] if codec decoding or event deserialization fails.
    pub fn decode_event(&self, value: Value) -> HarvestResult<crate::event::WorkflowEvent> {
        Ok(self.decode_event_moving_payloads(value)?.0)
    }

    /// [`Self::decode_event`], plus `true` when the slow path ran.
    ///
    /// Serde cannot move a `Value` into a `Value` field. It visits the tree
    /// and builds a copy, one map node and one array at a time. Payloads are
    /// most of an event, so that copy is most of the decode cost.
    ///
    /// This lifts each decoded payload out of `data` and leaves `null` in its
    /// place. Serde then decodes a small event. Each payload moves into its
    /// field through [`WorkflowEvent::payload_slot`]. The key set that serde
    /// sees does not change. Every payload field is a `Value` or an
    /// `Option<Value>`, which accepts any JSON. So every error stays the same.
    ///
    /// A payload with no slot is either a key that the variant does not have,
    /// or a slot that `payload_slot` omits. The slow path puts it back and
    /// decodes again, so neither case loses data.
    ///
    /// [`WorkflowEvent::payload_slot`]: crate::event::WorkflowEvent::payload_slot
    fn decode_event_moving_payloads(
        &self,
        mut value: Value,
    ) -> HarvestResult<(crate::event::WorkflowEvent, bool)> {
        use crate::payload_store::PAYLOAD_FIELD_KEYS;

        let mut lifted: [Option<Value>; PAYLOAD_FIELD_KEYS.len()] = Default::default();
        if let Some(data) = value.get_mut("data") {
            for (slot, key) in lifted.iter_mut().zip(PAYLOAD_FIELD_KEYS) {
                if let Some(payload) = data.get_mut(key) {
                    let decoded = self.decode_payload_owned(std::mem::take(payload))?;
                    if decoded.is_null() {
                        continue;
                    }
                    *slot = Some(decoded);
                }
            }
        }
        let mut event = event_from_wire(value)?;
        let mut unplaced = false;
        for (slot, key) in lifted.iter_mut().zip(PAYLOAD_FIELD_KEYS) {
            let Some(payload) = slot.take() else {
                continue;
            };
            if let Some(field) = event.payload_slot(key) {
                field.fill(payload);
            } else {
                *slot = Some(payload);
                unplaced = true;
            }
        }
        if !unplaced {
            return Ok((event, false));
        }
        let mut wire = serde_json::to_value(&event)?;
        if let Some(data) = wire.get_mut("data").and_then(Value::as_object_mut) {
            for (slot, key) in lifted.into_iter().zip(PAYLOAD_FIELD_KEYS) {
                if let Some(payload) = slot {
                    data.insert(key.to_string(), payload);
                }
            }
        }
        Ok((serde_json::from_value(wire)?, true))
    }

    fn transform_event_data(&self, root: &mut Value) -> HarvestResult<()> {
        let Some(data) = root.get_mut("data") else {
            return Ok(());
        };
        // `value` is the arbitrary `ctx.side_effect(...)` closure result on a
        // SideEffectRecorded event (issue #384). Pre-#384 custom side effects
        // were stored under MarkerRecorded.details and were codec-encoded. The
        // new field must be encoded too, so a configured codec still encrypts /
        // compresses any secret or PII the closure captured. `value` is unique
        // to SideEffectRecorded among event variants, so no other event is
        // affected.
        // `last_completion_result` is a copy of a prior run's output frozen into the
        // WorkflowStarted event for scheduled carryover (issue #488). It must be encoded
        // too, so a configured codec encrypts/compresses any secret or PII the prior
        // output carried. It is unique to WorkflowStarted among event variants.
        for key in crate::payload_store::PAYLOAD_FIELD_KEYS {
            if let Some(payload) = data.get_mut(key) {
                // `root` is an owned `Value` at every call site, so `payload`
                // is owned data, not a borrow that a caller still needs.
                // `mem::take` moves it out and leaves `Value::Null` behind.
                // `encode_payload_owned` can then hand the unchanged value
                // back on the common (non-envelope) fast path, with no clone
                // of the whole JSON tree. If encoding fails, `?` returns
                // before the `Null` placeholder is ever observed. The caller
                // discards the partially-transformed `value` with the error
                // (see `encode_lifted_slowly`).
                let owned = std::mem::take(payload);
                *payload = self.encode_payload_owned(owned)?;
            }
        }
        Ok(())
    }

    /// Encode ONE payload-bearing field into a codec envelope under the
    /// **active** key (issue #948).
    ///
    /// Returns `payload` unchanged when the active codec is the identity
    /// codec. The one exception: `payload` is itself already shaped like a
    /// recognized codec envelope, nested or legacy flat — see "The escape
    /// case" below. The emitted envelope carries a [`CODEC_ENVELOPE_KID_KEY`]
    /// only when the active key id is not [`CODEC_LEGACY_KEY_ID`].
    ///
    /// Public so the re-encryption sweep can re-encode a field it has just
    /// decoded with a retired key, without duplicating the envelope-writing
    /// rules.
    ///
    /// # The escape case (issue #1253)
    ///
    /// An identity-codec deployment stores payload fields verbatim, with no
    /// envelope at all. That is the whole point of the identity codec.
    ///
    /// Suppose `payload`, or anything nested inside it, happens to already
    /// be shaped like a codec envelope. Storing it verbatim is then exactly
    /// the collision issue #1253 reports. A later lossy read cannot tell
    /// that plaintext apart from real ciphertext by shape alone.
    /// [`decode_value_lossy`](Self::decode_value_lossy) looks for that shape
    /// at every depth, not only the field root.
    ///
    /// So this checks the payload tree, root and every descendant, before
    /// the identity fast-path bails out. When any node matches, encoding
    /// falls through to the normal flow instead. For the
    /// identity codec that means wrapping the WHOLE `payload` byte-for-byte
    /// — via `IdentityCodec::encode`, the identity function — in a nested
    /// envelope naming `codec_id: "identity"`.
    /// [`decode_payload`] reverses it the same way it reverses any other
    /// envelope, recovering `payload` unchanged, because `"identity"` is
    /// always registered.
    ///
    /// This closes the collision **by construction, not by improbability**,
    /// for everything written through this method from here on. Nothing
    /// this method ever stores can be shaped like a recognized envelope
    /// without actually being one.
    ///
    /// A **keyed** write does not nest, even though it is also enveloped
    /// here — see the private `envelope` builder's doc for why. Its shape
    /// must stay exactly what issue #948 already fleet-gates, because
    /// nothing gates the moment a *pre-existing* rotated deployment's
    /// binary gets upgraded.
    ///
    /// **Residual gap.** The fleet-readiness gate
    /// (`codec_rotation::activate_codec_key`) only runs when an operator
    /// explicitly activates a keyed codec. It is not consulted here,
    /// because this escape path can fire on a deployment that has never
    /// rotated a key at all. So a worker running a pre-#1253 binary cannot
    /// parse a nested envelope this escape path wrote. It falls through
    /// `codec_envelope_parts`'s flat-only check, and hands the wrapped
    /// object to workflow code as literal data, same as any other
    /// unrecognized shape.
    ///
    /// That is silently wrong output, not silent data loss. The original
    /// collision this method closes was the latter kind — corrupted by a
    /// re-encryption sweep that could never be undone. Triggering this gap
    /// needs both the pre-existing collision, independently assessed as
    /// remote, and a live mixed-binary rollout window. So it is accepted
    /// and documented rather than gated: upgrade every reader before
    /// relying on data that might hit it.
    ///
    /// **Second residual gap: history predating this shape.** Recognizing
    /// the nested shape at all is a new discriminator over an
    /// already-populated log. Take a row written by identity before this
    /// fix shipped, with no escape guard yet to apply. If it happens to
    /// already match the nested shape, it reads as ciphertext now. That is
    /// the same collision this method exists to close, just for a row
    /// this method never had a chance to escape.
    ///
    /// That residual is identical in kind to the flat shapes' own
    /// pre-existing risk — see [`codec_envelope_parts`]'s doc. It is just
    /// as unfixable without rewriting history. Every reserved marker this
    /// crate has ever introduced carried it once, at the moment it was
    /// introduced.
    ///
    /// # Errors
    ///
    /// [`HarvestError`] when serialization or the codec's `encode` fails.
    pub fn encode_payload(&self, payload: &Value) -> HarvestResult<Value> {
        let (key_id, codec) = self.active_codec();
        let is_identity = codec.codec_id() == "identity";
        if is_identity && !payload_or_a_descendant_is_a_codec_envelope(payload) {
            return Ok(payload.clone());
        }
        let raw = serde_json::to_vec(payload)?;
        let encoded = codec
            .encode(&raw)
            .map_err(|e| HarvestError::Codec(e.to_string()))?;
        Ok(Self::envelope(
            codec.codec_id(),
            key_id.as_deref().unwrap_or(CODEC_LEGACY_KEY_ID),
            &encoded,
            // Reaching this point with the identity codec is only possible
            // via the escape case above (the non-colliding case already
            // returned). Force nesting even though the key id is legacy, so
            // the escaped value is unambiguously an envelope — see
            // `encode_payload`'s doc.
            is_identity,
        ))
    }

    /// [`PayloadCodecs::encode_payload`], taking `payload` by value.
    ///
    /// [`PayloadCodecs::transform_event_data`] already owns the whole event
    /// tree it walks. Its per-field call here hands over ownership (via
    /// `std::mem::take`) instead of borrowing. The identity fast path
    /// below can then return the value it was already given. It avoids
    /// cloning it, on the hot write path every event append runs.
    ///
    /// Deliberately **not** implemented by cloning into
    /// [`PayloadCodecs::encode_payload`]. That would add a full-payload
    /// clone to the non-identity (real-codec) slow path. The borrowing
    /// version never paid that cost (PR #1710). The two
    /// stay independent so neither path regresses the other.
    fn encode_payload_owned(&self, payload: Value) -> HarvestResult<Value> {
        let (key_id, codec) = self.active_codec();
        let is_identity = codec.codec_id() == "identity";
        if is_identity && !payload_or_a_descendant_is_a_codec_envelope(&payload) {
            return Ok(payload);
        }
        let raw = serde_json::to_vec(&payload)?;
        let encoded = codec
            .encode(&raw)
            .map_err(|e| HarvestError::Codec(e.to_string()))?;
        Ok(Self::envelope(
            codec.codec_id(),
            key_id.as_deref().unwrap_or(CODEC_LEGACY_KEY_ID),
            &encoded,
            // Reaching this point with the identity codec is only possible
            // via the escape case above (the non-colliding case already
            // returned). Force nesting even though the key id is legacy, so
            // the escaped value is unambiguously an envelope — see
            // `encode_payload`'s doc.
            is_identity,
        ))
    }

    /// Encode ONE payload-bearing field under a **specific registered key id**
    /// (issue #948).
    ///
    /// The re-encryption sweep uses this rather than
    /// [`PayloadCodecs::encode_payload`] for two reasons, both correctness:
    ///
    /// 1. **It cannot silently decrypt.** `encode_payload` returns the payload
    ///    unchanged when the active codec is the identity codec. That is
    ///    correct on the write path, but catastrophic on the sweep path. There
    ///    the value in hand is freshly decoded *plaintext*, and returning it
    ///    unchanged would commit cleartext over ciphertext. The active key can
    ///    be flipped at runtime from another thread. So a check-then-encode
    ///    against `encode_payload` has a real window. This refuses an identity
    ///    codec at the point of use, which closes the window structurally.
    /// 2. **It pins one key for a whole row.** Re-encoding each field through
    ///    "whatever is active right now" could straddle a mid-row flip and
    ///    leave a half-rotated row. The sweep resolves the key id once and
    ///    passes it here for every field.
    ///
    /// Emits a [`CODEC_ENVELOPE_KID_KEY`] only when `key_id` is not
    /// [`CODEC_LEGACY_KEY_ID`], exactly like `encode_payload`.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::UnknownCodecKey`] when `key_id` is not registered.
    /// - [`HarvestError::Config`] when the codec registered under `key_id` is
    ///   the identity codec (see reason 1 above).
    /// - [`HarvestError`] when serialization or the codec's `encode` fails.
    pub fn encode_payload_under(&self, key_id: &str, payload: &Value) -> HarvestResult<Value> {
        let raw = serde_json::to_vec(payload)?;
        self.encode_payload_bytes_under(key_id, &raw)
    }

    /// [`PayloadCodecs::encode_payload_under`], taking raw plaintext bytes
    /// rather than a `Value` to serialize (issue #948).
    ///
    /// Pairs with [`PayloadCodecs::decode_payload_bytes`]. Together they let
    /// the re-encryption sweep ([`crate::codec_rotation`]) migrate a field's
    /// ciphertext onto a new key without ever parsing or re-serializing its
    /// JSON structure. The sweep rewrites ciphertext only and never needs the
    /// decoded value.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::encode_payload_under`].
    pub(crate) fn encode_payload_bytes_under(
        &self,
        key_id: &str,
        raw: &[u8],
    ) -> HarvestResult<Value> {
        let codec = self
            .codec_for_key(key_id)
            .ok_or_else(|| HarvestError::UnknownCodecKey {
                key_id: key_id.to_string(),
                codec_id: String::new(),
            })?;
        if codec.codec_id() == "identity" {
            return Err(HarvestError::Config(format!(
                "refusing to encode under codec key id {key_id:?}: it is registered to the \
                 identity codec, and writing its output would replace stored ciphertext with \
                 plaintext"
            )));
        }
        let encoded = codec
            .encode(raw)
            .map_err(|e| HarvestError::Codec(e.to_string()))?;
        // Never the escape case: identity is refused above, so this key id
        // is always a genuinely active rotation key.
        Ok(Self::envelope(codec.codec_id(), key_id, &encoded, false))
    }

    /// Build the stored envelope for `encoded`, omitting `kid` for the legacy
    /// key id — an absent `kid` is defined to mean [`CODEC_LEGACY_KEY_ID`],
    /// see [`CODEC_ENVELOPE_KID_KEY`].
    ///
    /// The only place in this crate that writes an envelope, so there is
    /// exactly one code path that decides the wire shape.
    ///
    /// **Shape (issue #1253):** nested — [`CODEC_ENVELOPE_VERSION_NESTED`] —
    /// only when `force_nested` is set. That flag is the
    /// [`PayloadCodecs::encode_payload`] collision-escape case.
    ///
    /// Otherwise flat: [`CODEC_ENVELOPE_VERSION_KEYED`] when `key_id` is not
    /// [`CODEC_LEGACY_KEY_ID`], else [`CODEC_ENVELOPE_VERSION_LEGACY`] —
    /// byte-identical to every issue #948 envelope, keyed or not.
    ///
    /// **Deliberately not gated on `key_id` alone.** An earlier version of
    /// this fix nested every keyed write. It reasoned that key activation
    /// was already fleet-gated by `codec_rotation::activate_codec_key`.
    ///
    /// That gate only runs when an operator calls it, though.
    /// `HarvestBuilder`'s `payload_codec_key`/`active_payload_codec_key`
    /// register and activate a key entirely locally, at process startup,
    /// with no fleet check at all. A deployment that has used that path
    /// since before this fix shipped would start emitting envelopes older
    /// binaries cannot parse. That happens the moment a single worker
    /// upgrades — silent wrong data. It is the exact hazard
    /// [`PayloadCodecs::set_active_key`]'s rollout-ordering doc warns
    /// against, with no way to enforce the ordering at all.
    ///
    /// Keyed writes staying flat avoids this. Nothing about their wire
    /// shape changes, so there is nothing new to roll out in order. Only
    /// the escape case is new. It is new *behavior* — a value that was
    /// previously corrupted is now protected — not a changed shape for
    /// anything already relied upon.
    fn envelope(codec_id: &str, key_id: &str, encoded: &[u8], force_nested: bool) -> Value {
        let keyed = key_id != CODEC_LEGACY_KEY_ID;
        let data = Value::from(base64::engine::general_purpose::STANDARD.encode(encoded));
        if force_nested {
            let mut nested = serde_json::Map::with_capacity(3);
            nested.insert("codec_id".to_string(), Value::from(codec_id));
            if keyed {
                nested.insert(CODEC_ENVELOPE_KID_KEY.to_string(), Value::from(key_id));
            }
            nested.insert("data".to_string(), data);
            let mut envelope = serde_json::Map::with_capacity(1);
            envelope.insert(CODEC_ENVELOPE_KEY.to_string(), Value::Object(nested));
            return Value::Object(envelope);
        }
        let mut envelope = serde_json::Map::with_capacity(4);
        envelope.insert(
            CODEC_ENVELOPE_KEY.to_string(),
            Value::from(if keyed {
                CODEC_ENVELOPE_VERSION_KEYED
            } else {
                CODEC_ENVELOPE_VERSION_LEGACY
            }),
        );
        envelope.insert("codec_id".to_string(), Value::from(codec_id));
        if keyed {
            envelope.insert(CODEC_ENVELOPE_KID_KEY.to_string(), Value::from(key_id));
        }
        envelope.insert("data".to_string(), data);
        Value::Object(envelope)
    }

    /// Decode ONE payload-bearing field, resolving whichever registered key the
    /// envelope names (issue #948) — so a mixed-key history decodes
    /// transparently throughout a rotation window.
    ///
    /// Returns `payload` unchanged when it is not a codec envelope (plaintext,
    /// an offload reference envelope, an erase tombstone).
    ///
    /// Public for the same reason as [`PayloadCodecs::encode_payload`].
    ///
    /// # Errors
    ///
    /// - [`HarvestError::UnknownCodecKey`] when the envelope names an explicit
    ///   key id that is not registered (a key retired too early).
    /// - [`HarvestError::UnknownPayloadCodec`] when a kid-less envelope names a
    ///   `codec_id` that is not registered.
    /// - [`HarvestError`] on invalid base64, a codec `decode` failure, or
    ///   plaintext that is not valid JSON.
    pub fn decode_payload(&self, payload: &Value) -> HarvestResult<Value> {
        let Some(parts) = codec_envelope_parts(payload) else {
            return Ok(payload.clone());
        };
        let decoded = self.decode_envelope_bytes(&parts)?;
        Ok(serde_json::from_slice(&decoded)?)
    }

    /// Turn encoding of the codec columns on or off (issue #1979).
    ///
    /// The codec columns are the entries of `codec_rotation::CODEC_COLUMNS`
    /// (issue #1979, issue #2043). The coverage table in
    /// `docs/security-posture.md` gives a reason for each column that stays
    /// clear. The default is off.
    ///
    /// Readers always decode these columns, whatever this switch says. So
    /// turn it on only after every process in the fleet runs a release that
    /// reads them. An older reader takes an envelope for literal data.
    ///
    /// Every clone shares the switch, so a change reaches every holder at
    /// once.
    pub fn set_column_encoding(&self, on: bool) {
        self.columns.store(on, Ordering::Release);
    }

    /// The column sweep cursor stored for `shard_id` (issue #2054).
    #[cfg(feature = "db")]
    pub(crate) fn column_cursor(&self, shard_id: i32) -> Option<ColumnCursor> {
        self.column_cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&shard_id)
            .cloned()
    }

    /// Store the column sweep cursor for `shard_id` (issue #2054).
    #[cfg(feature = "db")]
    pub(crate) fn set_column_cursor(&self, shard_id: i32, cursor: ColumnCursor) {
        self.column_cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(shard_id, cursor);
    }

    /// Whether writes encode the codec columns (issue #1979).
    #[must_use]
    pub fn column_encoding(&self) -> bool {
        self.columns.load(Ordering::Acquire)
    }

    /// Encode one codec-column value for a write (issue #1979).
    ///
    /// With column encoding on, it encodes like
    /// [`PayloadCodecs::encode_payload`], under the active key. With it off,
    /// it returns `value` unchanged, except in one case. A value shaped like
    /// a codec envelope, at any depth, is wrapped in an identity envelope, as
    /// `encode_payload` does (issue #1253). Engine reads always decode, so
    /// without this a caller could store an envelope-shaped value that a
    /// later read unwraps.
    ///
    /// # Errors
    ///
    /// [`HarvestError`] when serialization or the codec's `encode` fails.
    pub fn encode_column(&self, value: &Value) -> HarvestResult<Value> {
        if self.column_encoding() {
            return self.encode_payload(value);
        }
        Ok(escape_envelope_shape(value)?.unwrap_or_else(|| value.clone()))
    }

    /// [`PayloadCodecs::encode_column`] for a shared value.
    ///
    /// While column encoding is off, this usually returns a second handle to
    /// the same allocation. So a large input is not copied.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::encode_column`].
    pub fn encode_shared_column(
        &self,
        value: &crate::shared_json::SharedJson,
    ) -> HarvestResult<crate::shared_json::SharedJson> {
        if self.column_encoding() {
            return Ok(self.encode_payload(value)?.into());
        }
        Ok(escape_envelope_shape(value)?.map_or_else(|| value.clone(), Into::into))
    }

    /// [`PayloadCodecs::encode_column`] for an optional column.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::encode_column`].
    pub fn encode_column_opt(&self, value: Option<&Value>) -> HarvestResult<Option<Value>> {
        value.map(|v| self.encode_column(v)).transpose()
    }

    /// Decode one codec-column value for an engine read (issue #1979).
    ///
    /// A value that is not an envelope comes back unchanged. That covers
    /// plaintext written while column encoding was off, and an erasure
    /// tombstone. This read is strict: a missing key or bad ciphertext is an
    /// error, never a guess. Operator views use
    /// [`PayloadCodecs::decode_value_lossy`] instead.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::decode_payload`].
    pub fn decode_column(&self, value: &Value) -> HarvestResult<Value> {
        self.decode_payload(value)
    }

    /// [`PayloadCodecs::decode_column`] for an optional column.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::decode_column`].
    pub fn decode_column_opt(&self, value: Option<&Value>) -> HarvestResult<Option<Value>> {
        value.map(|v| self.decode_column(v)).transpose()
    }

    /// Whether a codec-column write stores ciphertext (issue #2043).
    ///
    /// Column encoding must be on. The codec of new writes must not be the
    /// identity codec. With no keyed codec, the default codec encodes new
    /// writes, so it counts.
    #[must_use]
    pub fn column_writes_encrypt(&self) -> bool {
        self.column_encoding()
            && self
                .active_codec_id()
                .unwrap_or_else(|| self.default_codec_id())
                != "identity"
    }

    /// Whether the stored codec-column cell `stored` already holds `value`,
    /// so that a write of `value` can keep the cell (issue #2043).
    ///
    /// Each encode takes a new nonce, so the check cannot compare bytes. It
    /// decodes `stored` and compares the plaintext. A write that keeps the
    /// cell needs no encode, so a converged write works while the encoder is
    /// down.
    ///
    /// While writes encrypt, a cell in clear never matches. The write then
    /// stores the value encoded.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::decode_column`], when `stored` does not decode.
    pub fn stored_column_holds(&self, stored: &Value, value: &Value) -> HarvestResult<bool> {
        if self.column_writes_encrypt() && !is_codec_envelope(stored) {
            return Ok(false);
        }
        Ok(self.decode_column(stored)? == *value)
    }

    /// [`PayloadCodecs::encode_column`] for a context header map
    /// (issue #2043). The whole map is one cell.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::encode_column`].
    pub fn encode_headers(
        &self,
        headers: &std::collections::HashMap<String, String>,
    ) -> HarvestResult<Value> {
        self.encode_column(&serde_json::to_value(headers).map_err(HarvestError::Serialization)?)
    }

    /// Decode a stored header cell into a header map (issue #2043).
    ///
    /// A codec failure is an error, never an empty map. A header can carry a
    /// tenant or a trace, so a missing key must not drop it without a sound.
    /// A decoded value that is not a string map reads as no headers. That is
    /// the contract for a row from before column encoding.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::decode_column`].
    pub fn decode_headers(
        &self,
        stored: &Value,
    ) -> HarvestResult<std::collections::HashMap<String, String>> {
        let plain = self.decode_column(stored)?;
        Ok(serde_json::from_value(plain).unwrap_or_default())
    }

    /// [`PayloadCodecs::decode_headers`] for an optional cell. No cell means
    /// no headers.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::decode_headers`].
    pub fn decode_headers_opt(
        &self,
        stored: Option<&Value>,
    ) -> HarvestResult<std::collections::HashMap<String, String>> {
        stored.map_or_else(
            || Ok(std::collections::HashMap::new()),
            |v| self.decode_headers(v),
        )
    }

    /// Re-encode a stored column value for a copy into a new row (issue #2065).
    ///
    /// A retry, a continue-as-new successor and a reset fork are new writes.
    /// With column encoding on, this decodes `stored`, then encodes it as
    /// [`PayloadCodecs::encode_column`] does. A clear legacy value is encoded,
    /// and ciphertext moves to the active key. With column encoding off, the
    /// copy keeps the stored bytes, so it never turns ciphertext into clear.
    /// A value this registry cannot decode, or that decodes to bytes which are
    /// not JSON, also keeps its stored bytes. The copy never loses or guesses a
    /// value.
    ///
    /// # Errors
    ///
    /// [`HarvestError`] when the codec fails to encode the decoded value.
    #[cfg(feature = "db")]
    pub(crate) fn recode_column_for_copy(&self, stored: &Value) -> HarvestResult<Value> {
        // Read the switch once. A concurrent flip must not leave a decoded
        // value to be stored in clear.
        if !self.column_encoding() {
            return Ok(stored.clone());
        }
        match self.decode_column(stored) {
            Ok(plain) => self.encode_payload(&plain),
            Err(error)
                if error.is_codec_failure() || matches!(error, HarvestError::Serialization(_)) =>
            {
                Ok(stored.clone())
            }
            Err(error) => Err(error),
        }
    }

    /// [`PayloadCodecs::recode_column_for_copy`] for an optional column.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::recode_column_for_copy`].
    #[cfg(feature = "db")]
    pub(crate) fn recode_column_opt_for_copy(
        &self,
        stored: Option<&Value>,
    ) -> HarvestResult<Option<Value>> {
        stored.map(|v| self.recode_column_for_copy(v)).transpose()
    }

    /// [`PayloadCodecs::decode_payload`], taking `payload` by value.
    ///
    /// [`PayloadCodecs::decode_event_moving_payloads`] already owns the whole event
    /// tree it walks. Its per-field call here hands over ownership (via
    /// `std::mem::take`) instead of borrowing. The not-an-envelope fast
    /// path below can then return the value it was already given. It
    /// avoids cloning it, once per payload-bearing field of every event,
    /// on the hot read/replay path every history load runs.
    ///
    /// Deliberately **not** implemented by cloning into
    /// [`PayloadCodecs::decode_payload`]. That would add a full-envelope
    /// clone, including its base64 ciphertext, to the codec-envelope slow
    /// path. The borrowing version never paid that cost. It decodes
    /// straight from the borrow.
    ///
    /// The production continue-as-new carryover path in `worker.rs` calls
    /// the borrowing version on a real envelope (PR #1710). The two stay
    /// independent so neither path regresses the other.
    fn decode_payload_owned(&self, payload: Value) -> HarvestResult<Value> {
        let Some(parts) = codec_envelope_parts(&payload) else {
            return Ok(payload);
        };
        let decoded = self.decode_envelope_bytes(&parts)?;
        Ok(serde_json::from_slice(&decoded)?)
    }

    /// [`PayloadCodecs::decode_payload`], returning the raw plaintext bytes
    /// instead of a parsed `Value` (issue #948).
    ///
    /// The re-encryption sweep ([`crate::codec_rotation`]) migrates a field's
    /// ciphertext from one registered key to another. It never inspects or
    /// modifies the decoded structure. A full `Value` here would exist only
    /// for [`PayloadCodecs::encode_payload_bytes_under`] to re-serialize it
    /// back to bytes at once. That is a `serde_json::Value` tree, with its
    /// heap-backed `Map`, built and torn down for nothing. It would happen on
    /// every field, of every row, of every sweep batch, forever, on any
    /// deployment that rotates keys.
    ///
    /// The bytes are still **validated** as well-formed JSON, via
    /// `serde_json::from_slice::<serde::de::IgnoredAny>`. That walks the
    /// document to confirm its syntax without allocating a `Value` for it. So
    /// a codec that "successfully" decodes corrupt or mismatched ciphertext
    /// into garbage bytes is caught here, exactly as
    /// [`PayloadCodecs::decode_payload`] would catch it. The sweep then counts
    /// the row unresolved, and does not write the garbage back out under a
    /// new key.
    ///
    /// Returns `Ok(None)` when `payload` is not a codec envelope, exactly
    /// like [`codec_envelope_key_id`] returning `None`. The re-encryption
    /// sweep confirms that `payload` names a key id via that function before
    /// it calls this one. So `None` is unreachable at its call site. It is
    /// still returned, not assumed. That is the same defensive choice
    /// [`crate::codec_rotation::reencrypt_event_payload_fields_under`] makes
    /// for its own "cannot happen" branch.
    ///
    /// # Errors
    ///
    /// As [`PayloadCodecs::decode_payload`], including
    /// [`HarvestError::Serialization`] when the decoded bytes are not valid
    /// JSON.
    pub fn decode_payload_bytes(&self, payload: &Value) -> HarvestResult<Option<Vec<u8>>> {
        let Some(parts) = codec_envelope_parts(payload) else {
            return Ok(None);
        };
        let decoded = self.decode_envelope_bytes(&parts)?;
        serde_json::from_slice::<serde::de::IgnoredAny>(&decoded)?;
        Ok(Some(decoded))
    }

    /// Decode one already-shape-verified envelope's ciphertext to raw
    /// plaintext bytes. Shared by [`PayloadCodecs::decode_payload`] (which
    /// parses the result as JSON) and [`PayloadCodecs::decode_payload_bytes`]
    /// (which does not).
    fn decode_envelope_bytes(&self, parts: &CodecEnvelopeParts<'_>) -> HarvestResult<Vec<u8>> {
        let codec = self.resolve_decoder(parts).ok_or_else(|| {
            if parts.kid.is_some() {
                HarvestError::UnknownCodecKey {
                    key_id: parts.key_id().to_string(),
                    codec_id: parts.codec_id.to_string(),
                }
            } else {
                HarvestError::UnknownPayloadCodec {
                    id: parts.codec_id.to_string(),
                }
            }
        })?;
        let encoded = base64::engine::general_purpose::STANDARD
            .decode(parts.encoded_b64)
            .map_err(|e| HarvestError::Codec(e.to_string()))?;
        codec
            .decode(&encoded)
            .map_err(|e| HarvestError::Codec(e.to_string()))
    }

    /// Decode one already-shape-verified envelope, mapping every failure mode
    /// to the typed [`undecodable_marker`] instead of an error (issue #608).
    ///
    /// `Ok(plaintext)` on success, `Err(marker)` on failure. The caller
    /// substitutes whichever it gets, so a bad key / rotated-away codec can
    /// never fail the surrounding response.
    fn decode_envelope_lossy(&self, parts: &CodecEnvelopeParts<'_>) -> Result<Value, Value> {
        let codec_id = parts.codec_id;
        let Some(codec) = self.resolve_decoder(parts) else {
            // An explicit, unregistered `kid` is a *key* miss (issue #948). A
            // kid-less envelope whose `codec_id` is unknown keeps the pre-#948
            // reason, so existing operator tooling reads unchanged.
            let reason = if parts.kid.is_some() {
                UNDECODABLE_REASON_UNKNOWN_KEY
            } else {
                UNDECODABLE_REASON_UNKNOWN_CODEC
            };
            return Err(undecodable_marker(codec_id, reason));
        };
        let Ok(encoded) = base64::engine::general_purpose::STANDARD.decode(parts.encoded_b64)
        else {
            return Err(undecodable_marker(
                codec_id,
                UNDECODABLE_REASON_INVALID_BASE64,
            ));
        };
        let Ok(decoded) = codec.decode(&encoded) else {
            return Err(undecodable_marker(codec_id, UNDECODABLE_REASON_CODEC_ERROR));
        };
        serde_json::from_slice(&decoded)
            .map_err(|_| undecodable_marker(codec_id, UNDECODABLE_REASON_INVALID_JSON))
    }

    /// Tolerantly decode every codec envelope found anywhere inside `value`,
    /// in place, for the operator read path (issue #608).
    ///
    /// Infallible. A per-envelope failure replaces that one field with an
    /// [`UNDECODABLE_MARKER_KEY`] marker, and the walk continues. The marker
    /// holds a bounded `UNDECODABLE_REASON_*` reason, never ciphertext or
    /// codec error text. One un-decryptable field never fails the surrounding
    /// response.
    ///
    /// Single-pass: a decoded result is **never** re-scanned, so
    /// envelope-shaped plaintext (business data, a frozen
    /// `last_completion_result` copy) is preserved verbatim as data. Offload
    /// envelopes (`_harvest_offload_envelope`), erase tombstones
    /// (`_harvest_erased`), and malformed near-envelopes pass through
    /// untouched, exactly as the strict `decode_event` path tolerates them.
    ///
    /// This is a read-path helper for in-memory response copies only — it
    /// must never be applied to values that are written back to storage.
    pub fn decode_value_lossy(&self, value: &mut Value) -> LossyDecodeOutcome {
        let mut outcome = LossyDecodeOutcome::default();
        self.decode_value_lossy_inner(value, &mut outcome);
        outcome
    }

    /// [`PayloadCodecs::decode_value_lossy`] for one codec-column value
    /// (issue #1979).
    ///
    /// A column write can wrap the whole value in one envelope: the column
    /// codec, or the identity escape while the switch is off. This removes
    /// that layer first, then decodes the result as
    /// `decode_value_lossy` does. So a read shows the same value whether the
    /// switch is off or on, and the same value as a row written before
    /// issue #1979. A layer that fails to decode becomes a marker, as in
    /// `decode_value_lossy`.
    ///
    /// The second pass is deliberate (issue #2054). A business value that is
    /// itself an envelope decodes here. [`PayloadCodecs::decode_column`]
    /// returns it as written. The difference is intended: an old row has
    /// nested envelopes and no column layer.
    ///
    /// For the operator read path only. Never write the result back.
    pub fn decode_column_lossy(&self, value: &mut Value) -> LossyDecodeOutcome {
        if codec_envelope_parts(value).is_none() {
            return self.decode_value_lossy(value);
        }
        let layer = self.decode_value_lossy(value);
        if layer.failed > 0 {
            return layer;
        }
        layer.merged(self.decode_value_lossy(value))
    }

    fn decode_value_lossy_inner(&self, value: &mut Value, outcome: &mut LossyDecodeOutcome) {
        let replacement =
            codec_envelope_parts(value).map(|parts| self.decode_envelope_lossy(&parts));
        if let Some(result) = replacement {
            match result {
                Ok(plaintext) => {
                    outcome.decoded = outcome.decoded.saturating_add(1);
                    *value = plaintext;
                }
                Err(marker) => {
                    outcome.failed = outcome.failed.saturating_add(1);
                    *value = marker;
                }
            }
            // Single-pass rule: never recurse into a decoded result.
            return;
        }
        match value {
            Value::Object(map) => {
                for child in map.values_mut() {
                    self.decode_value_lossy_inner(child, outcome);
                }
            }
            Value::Array(items) => {
                for child in items.iter_mut() {
                    self.decode_value_lossy_inner(child, outcome);
                }
            }
            _ => {}
        }
    }

    /// Tolerant decode for TEXT columns (execution / dead-letter `error`)
    /// that may carry a serialized codec envelope (issue #608).
    ///
    /// Returns `(Some(decoded), outcome)` only when `raw` parses as JSON and
    /// that JSON is **exactly** a codec envelope. `(None, default)` means
    /// "leave the original string untouched": plain error text, or JSON that
    /// is not an envelope. A decoded plain-string payload is returned
    /// unwrapped, because the original error was a plain string before
    /// encoding. Any other decoded JSON is returned serialized. A decode
    /// failure returns the [`undecodable_marker`] serialized to a string,
    /// counted in the outcome as `failed`.
    #[must_use]
    pub fn decode_error_string_lossy(&self, raw: &str) -> (Option<String>, LossyDecodeOutcome) {
        let Ok(parsed) = serde_json::from_str::<Value>(raw) else {
            return (None, LossyDecodeOutcome::default());
        };
        let Some(parts) = codec_envelope_parts(&parsed) else {
            return (None, LossyDecodeOutcome::default());
        };
        match self.decode_envelope_lossy(&parts) {
            Ok(plaintext) => {
                let decoded = match plaintext {
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                (
                    Some(decoded),
                    LossyDecodeOutcome {
                        decoded: 1,
                        failed: 0,
                    },
                )
            }
            Err(marker) => (
                Some(marker.to_string()),
                LossyDecodeOutcome {
                    decoded: 0,
                    failed: 1,
                },
            ),
        }
    }
}

/// RAII guard returned by [`PayloadCodecs::pin_key_for_sweep`] (issue #1251).
///
/// Holds one key id pinned against retirement for as long as the guard lives.
/// Dropping it always releases the pin — on the happy path, and on an early
/// return from a batch that hit an error. A failed batch can therefore
/// never leave a key permanently unretirable.
#[must_use = "the key is pinned only while this guard is alive; dropping it immediately un-pins"]
pub struct SweepKeyPin {
    codecs: PayloadCodecs,
    key_id: String,
}

impl Drop for SweepKeyPin {
    fn drop(&mut self) {
        self.codecs.unpin_key_for_sweep(&self.key_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[derive(Debug)]
    struct ReverseCodec;

    impl PayloadCodec for ReverseCodec {
        fn codec_id(&self) -> &'static str {
            "reverse"
        }
        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
            let mut v = raw.to_vec();
            v.reverse();
            Ok(v)
        }
        fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
            let mut v = encoded.to_vec();
            v.reverse();
            Ok(v)
        }
    }

    // ── advertise_codec_capability (issue #1244) ─────────────────────────

    #[test]
    fn advertise_codec_capability_adds_the_label_to_an_empty_object() {
        let merged = advertise_codec_capability(&json!({}), &[]);
        assert_eq!(
            merged[CODEC_ENVELOPE_CAPABILITY_LABEL],
            CODEC_ENVELOPE_VERSION_KEYED
        );
        assert_eq!(merged[CODEC_REGISTERED_KEY_IDS_LABEL], json!([]));
    }

    #[test]
    fn advertise_codec_capability_preserves_operator_labels() {
        let merged = advertise_codec_capability(
            &json!({"gpu": "true", "region": "eu-west-1"}),
            &["k1".to_string()],
        );
        assert_eq!(merged["gpu"], "true");
        assert_eq!(merged["region"], "eu-west-1");
        assert_eq!(
            merged[CODEC_ENVELOPE_CAPABILITY_LABEL],
            CODEC_ENVELOPE_VERSION_KEYED
        );
        assert_eq!(merged[CODEC_REGISTERED_KEY_IDS_LABEL], json!(["k1"]));
    }

    #[test]
    fn advertise_codec_capability_overwrites_a_forged_lower_version() {
        // The label is engine-written, never operator-configured. A stale or
        // tampered value must never survive the merge. Issue #1244's whole
        // point is that this label can be trusted as this binary's true
        // capability.
        let merged = advertise_codec_capability(&json!({"codec_envelope_version": 1}), &[]);
        assert_eq!(
            merged[CODEC_ENVELOPE_CAPABILITY_LABEL],
            CODEC_ENVELOPE_VERSION_KEYED
        );
    }

    #[test]
    fn advertise_codec_capability_overwrites_forged_registered_keys() {
        // Same trust boundary as the version label above: this process's
        // actual registry always wins over anything already in `labels`.
        let merged = advertise_codec_capability(
            &json!({"codec_registered_key_ids": ["not-really-registered"]}),
            &["k1".to_string(), "k2".to_string()],
        );
        assert_eq!(merged[CODEC_REGISTERED_KEY_IDS_LABEL], json!(["k1", "k2"]));
    }

    #[test]
    fn advertise_codec_capability_replaces_a_non_object_labels_value() {
        let merged = advertise_codec_capability(&json!("not-an-object"), &[]);
        assert!(merged.is_object());
        assert_eq!(
            merged[CODEC_ENVELOPE_CAPABILITY_LABEL],
            CODEC_ENVELOPE_VERSION_KEYED
        );
    }

    #[test]
    fn string_valued_labels_recovers_operator_labels_past_the_merged_engine_keys() {
        // The exact shape `register_worker` / `heartbeat_worker` persist: an
        // operator string label alongside both engine-owned, non-string keys.
        let merged = advertise_codec_capability(
            &json!({"gpu": "true", "region": "eu-west-1"}),
            &["k1".to_string(), "k2".to_string()],
        );
        let labels = string_valued_labels(&merged);
        assert_eq!(
            labels.len(),
            2,
            "engine-owned non-string keys must be dropped, not fail the whole map: {labels:?}"
        );
        assert_eq!(labels.get("gpu").map(String::as_str), Some("true"));
        assert_eq!(labels.get("region").map(String::as_str), Some("eu-west-1"));
        assert!(!labels.contains_key(CODEC_ENVELOPE_CAPABILITY_LABEL));
        assert!(!labels.contains_key(CODEC_REGISTERED_KEY_IDS_LABEL));
    }

    #[test]
    fn string_valued_labels_on_a_non_object_value_is_empty() {
        assert!(string_valued_labels(&json!("not-an-object")).is_empty());
        assert!(string_valued_labels(&json!(null)).is_empty());
    }

    #[test]
    fn encode_then_decode_round_trips_workflow_event_payloads() {
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(Arc::new(ReverseCodec));

        let event = crate::event::WorkflowEvent::WorkflowStarted {
            input: serde_json::json!({"user":"alice"}),
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        };

        let encoded = codecs.encode_event(&event).expect("encode");
        assert_eq!(encoded["data"]["input"]["_harvest_codec_envelope"], 1);
        assert_eq!(encoded["data"]["input"]["codec_id"], "reverse");

        let decoded = codecs.decode_event(encoded).expect("decode");
        match decoded {
            crate::event::WorkflowEvent::WorkflowStarted { input, .. } => {
                assert_eq!(input, serde_json::json!({"user":"alice"}));
            }
            _ => panic!("unexpected event"),
        }
    }

    #[test]
    fn a_payload_shaped_like_an_offload_envelope_is_still_encoded() {
        // Issue #1243: the codec boundary must stay unconditional. A
        // workflow's own input can legally contain any JSON shape, including
        // one that happens to carry the offload discriminator key. Nothing may
        // use that shape as a signal to skip encoding. Doing so would store
        // the field in plaintext under a real codec.
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(Arc::new(ReverseCodec));

        let event = crate::event::WorkflowEvent::WorkflowStarted {
            input: serde_json::json!({
                "_harvest_offload_envelope": 1,
                "secret": "still must be encoded",
            }),
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        };

        let encoded = codecs.encode_event(&event).expect("encode");
        assert_eq!(
            encoded["data"]["input"]["_harvest_codec_envelope"], 1,
            "an offload-shaped user payload must still be wrapped in a codec envelope: {encoded}"
        );
    }

    #[test]
    fn encode_then_decode_round_trips_side_effect_recorded_value() {
        // issue #384: a custom side_effect closure result lands in
        // SideEffectRecorded.value and must be codec-encoded (encryption /
        // compression) just like the MarkerRecorded.details it replaced.
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(Arc::new(ReverseCodec));

        let event = crate::event::WorkflowEvent::SideEffectRecorded {
            kind: crate::event::SideEffectKind::Custom,
            name: Some("api_credential".to_string()),
            value: serde_json::json!({"token": "super-secret"}),
        };

        let encoded = codecs.encode_event(&event).expect("encode");
        // The value field is wrapped in a codec envelope (not stored raw)…
        assert_eq!(encoded["data"]["value"]["_harvest_codec_envelope"], 1);
        assert_eq!(encoded["data"]["value"]["codec_id"], "reverse");
        // …while the side-effect name (metadata) is left intact.
        assert_eq!(encoded["data"]["name"], "api_credential");

        let decoded = codecs.decode_event(encoded).expect("decode");
        match decoded {
            crate::event::WorkflowEvent::SideEffectRecorded { value, name, .. } => {
                assert_eq!(value, serde_json::json!({"token": "super-secret"}));
                assert_eq!(name.as_deref(), Some("api_credential"));
            }
            _ => panic!("unexpected event"),
        }
    }

    #[test]
    fn identity_codec_preserves_raw_payload_shape() {
        let codecs = PayloadCodecs::default();
        let event = crate::event::WorkflowEvent::WorkflowCompleted {
            output: serde_json::json!({"a": 1}),
        };
        let encoded = codecs.encode_event(&event).expect("encode");
        assert_eq!(encoded["data"]["output"], serde_json::json!({"a": 1}));
    }

    /// One event of each variant that carries a payload field.
    ///
    /// Each `Option` payload is `Some`, so every payload key is on the wire.
    #[allow(clippy::too_many_lines)]
    fn every_payload_bearing_event() -> Vec<crate::event::WorkflowEvent> {
        use crate::event::{SideEffectKind, WorkflowEvent};
        use crate::types::{
            ActivityExecId, ExecutionId, ExternalActivityToken, ExternalAwaitId, ExternalSignalId,
            ExternalTarget, ParentClosePolicy, UpdateId,
        };

        let some = || Some(json!(0));
        vec![
            WorkflowEvent::WorkflowStarted {
                input: json!(0),
                timestamp: jiff::Timestamp::now(),
                last_completion_result: some(),
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::WorkflowCompleted { output: json!(0) },
            WorkflowEvent::WorkflowFailed {
                error: "e".into(),
                error_type: None,
                details: some(),
                non_retryable: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id: ActivityExecId::new(),
                name: "a".into(),
                input: json!(0),
                queue: "q".into(),
            },
            WorkflowEvent::ActivityCompleted {
                activity_id: ActivityExecId::new(),
                output: json!(0),
            },
            WorkflowEvent::ActivityFailed {
                activity_id: ActivityExecId::new(),
                error: "e".into(),
                attempt: 1,
                error_type: "E".into(),
                non_retryable: false,
                details: some(),
            },
            WorkflowEvent::ActivityHeartbeat {
                activity_id: ActivityExecId::new(),
                details: json!(0),
            },
            WorkflowEvent::SignalReceived {
                signal_name: "s".into(),
                payload: json!(0),
            },
            WorkflowEvent::ChildWorkflowStarted {
                child_id: ExecutionId::new(),
                workflow_name: "w".into(),
                input: json!(0),
            },
            WorkflowEvent::ChildWorkflowCompleted {
                child_id: ExecutionId::new(),
                output: json!(0),
            },
            WorkflowEvent::ChildWorkflowFailed {
                child_id: ExecutionId::new(),
                error: "e".into(),
                error_type: None,
                details: some(),
                non_retryable: None,
            },
            WorkflowEvent::MarkerRecorded {
                name: "m".into(),
                details: json!(0),
            },
            WorkflowEvent::WorkflowContinuedAsNew {
                new_exec_id: ExecutionId::new(),
                input: json!(0),
                new_workflow_type: None,
            },
            WorkflowEvent::LocalActivityScheduled {
                activity_id: ActivityExecId::new(),
                name: "l".into(),
                input: json!(0),
                resolved: true,
                retry_policy: None,
                start_to_close_nanos: None,
            },
            WorkflowEvent::LocalActivityCompleted {
                activity_id: ActivityExecId::new(),
                output: json!(0),
            },
            WorkflowEvent::ActivityAwaitingExternal {
                activity_id: ActivityExecId::new(),
                token: ExternalActivityToken::new(),
                name: "a".into(),
                input: json!(0),
                queue: "q".into(),
                schedule_to_close_secs: 1,
            },
            WorkflowEvent::ActivityCompletedExternally {
                activity_id: ActivityExecId::new(),
                token: ExternalActivityToken::new(),
                output: json!(0),
            },
            WorkflowEvent::UpdateAdmitted {
                update_id: UpdateId::new(),
                name: "u".into(),
                input: json!(0),
                timestamp: jiff::Timestamp::now(),
            },
            WorkflowEvent::UpdateCompleted {
                update_id: UpdateId::new(),
                output: json!(0),
            },
            WorkflowEvent::ExternalSignalRequested {
                signal_id: ExternalSignalId::new(),
                target: ExternalTarget::ExecutionId(ExecutionId::new()),
                signal_name: "s".into(),
                payload: json!(0),
                idempotency_key: None,
            },
            WorkflowEvent::ChildWorkflowSpawnedDetached {
                child_id: ExecutionId::new(),
                workflow_name: "w".into(),
                input: json!(0),
                parent_close_policy: ParentClosePolicy::Abandon,
            },
            WorkflowEvent::SideEffectRecorded {
                kind: SideEffectKind::Custom,
                name: None,
                value: json!(0),
            },
            WorkflowEvent::ExternalAwaitResolved {
                await_id: ExternalAwaitId::new(),
                output: json!(0),
            },
            WorkflowEvent::ExternalAwaitFailed {
                await_id: ExternalAwaitId::new(),
                reason_code: "r".into(),
                message: None,
                error_type: None,
                details: some(),
                non_retryable: None,
            },
            WorkflowEvent::ForkActivityResultOverridden {
                activity_name: "a".into(),
                occurrence: 1,
                output: json!(0),
            },
        ]
    }

    /// The lifted decode in `decode_event` must match serde's own decode.
    ///
    /// A payload key without a slot sends the decode to the slow path. So
    /// this checks that every payload key of each payload-bearing variant
    /// has a slot.
    #[test]
    fn lifted_decode_matches_serde_for_every_payload_field() {
        let codecs = PayloadCodecs::default();
        let mut fields = 0;
        for event in every_payload_bearing_event() {
            let mut stored = serde_json::to_value(&event).expect("serialize");
            let data = stored["data"].as_object_mut().expect("data object");
            for key in crate::payload_store::PAYLOAD_FIELD_KEYS {
                if let Some(field) = data.get_mut(key) {
                    *field = json!({"key": key, "tree": [1, {"x": "y"}]});
                    fields += 1;
                }
            }

            let mut decoded = codecs.decode_event(stored.clone()).expect("decode");
            for key in crate::payload_store::PAYLOAD_FIELD_KEYS {
                if stored["data"].get(key).is_some() {
                    assert!(
                        decoded.payload_slot(key).is_some(),
                        "{} has no payload slot for `{key}`",
                        event.type_name()
                    );
                }
            }
            let plain: crate::event::WorkflowEvent =
                serde_json::from_value(stored.clone()).expect("serde decode");
            let decoded = serde_json::to_value(&decoded).expect("serialize");
            assert_eq!(decoded, serde_json::to_value(&plain).expect("serialize"));
            assert_eq!(decoded, stored, "{}", event.type_name());
        }
        assert_eq!(fields, 26, "one field per payload slot");
    }

    /// A null payload and a key that the variant lacks both read as serde
    /// reads them.
    #[test]
    fn lifted_decode_keeps_null_and_unknown_payload_keys() {
        let codecs = PayloadCodecs::default();

        let failed = json!({
            "type": "WorkflowFailed",
            "data": {"error": "e", "details": null}
        });
        match codecs.decode_event(failed).expect("decode") {
            crate::event::WorkflowEvent::WorkflowFailed { details, .. } => {
                assert_eq!(details, None);
            }
            other => panic!("unexpected {other:?}"),
        }

        let stray = json!({
            "type": "WorkflowCompleted",
            "data": {"output": {"a": 1}, "input": {"stray": true}}
        });
        let decoded = codecs.decode_event(stray.clone()).expect("decode");
        let plain: crate::event::WorkflowEvent = serde_json::from_value(stray).expect("serde");
        assert_eq!(
            serde_json::to_value(&decoded).expect("serialize"),
            serde_json::to_value(&plain).expect("serialize")
        );
        assert_eq!(
            serde_json::to_value(&decoded).expect("serialize"),
            json!({"type": "WorkflowCompleted", "data": {"output": {"a": 1}}})
        );
    }

    #[test]
    fn legacy_object_with_codec_id_but_not_envelope_is_not_decoded() {
        let codecs = PayloadCodecs::default();
        let event = serde_json::json!({
            "type": "WorkflowCompleted",
            "data": {
                "output": {
                    "codec_id": "business-field",
                    "value": 1
                }
            }
        });

        let decoded = codecs.decode_event(event).expect("decode");
        match decoded {
            crate::event::WorkflowEvent::WorkflowCompleted { output } => {
                assert_eq!(output["codec_id"], "business-field");
                assert_eq!(output["value"], 1);
            }
            _ => panic!("unexpected"),
        }
    }

    #[test]
    fn decode_unknown_codec_id_fails() {
        let codecs = PayloadCodecs::default();
        let bad = serde_json::json!({
            "type": "WorkflowCompleted",
            "data": {
                "output": {
                    "_harvest_codec_envelope": 1,
                    "codec_id": "missing",
                    "data": "e30="
                }
            }
        });

        let err = codecs.decode_event(bad).expect_err("must fail");
        assert!(matches!(err, HarvestError::UnknownPayloadCodec { .. }));
    }

    #[test]
    fn codec_envelope_survives_plain_event_serde_round_trip() {
        // Mechanism behind `store::load_history_undecoded` (issue #608,
        // PR #936). Payload fields on `WorkflowEvent` are opaque `Value`s. So
        // a stored non-identity envelope deserializes, and re-serializes,
        // verbatim when no codec transform is applied. This is what lets the
        // export handlers load an encrypted history without the strict
        // identity-only decode erroring `UnknownPayloadCodec`.
        let envelope = serde_json::json!({
            "_harvest_codec_envelope": 1,
            "codec_id": "kms-prod",
            "data": "bm90LXJlYWwtY2lwaGVydGV4dA==",
        });
        let stored = serde_json::json!({
            "type": "WorkflowCompleted",
            "data": { "output": envelope },
        });

        let event: crate::event::WorkflowEvent =
            serde_json::from_value(stored.clone()).expect("envelope must deserialize as-is");
        let round_tripped = serde_json::to_value(&event).expect("serialize");
        assert_eq!(
            round_tripped, stored,
            "an undecoded load must preserve the envelope byte-identical"
        );
    }

    // ── Tolerant read-path decode (issue #608) ────────────────────────────────
    //
    // `decode_value_lossy` / `decode_error_string_lossy` are the operator
    // read-path siblings of the strict `decode_event`: infallible, recursive,
    // per-field graceful degrade via the `_harvest_undecodable` marker.
    // (`base64::Engine` is already in scope via `use super::*`.)

    /// A codec whose `decode` always fails — exercises the graceful-degrade
    /// marker path (bad key / corrupt ciphertext at read time).
    #[derive(Debug)]
    struct FailingCodec;

    impl PayloadCodec for FailingCodec {
        fn codec_id(&self) -> &'static str {
            "failing"
        }
        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(raw.to_vec())
        }
        fn decode(&self, _encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
            Err(CodecError("simulated bad key".to_string()))
        }
    }

    /// Registry with `ReverseCodec` + `FailingCodec` registered (identity is
    /// always present); default stays identity so encoding elsewhere is inert.
    fn lossy_test_codecs() -> PayloadCodecs {
        let mut codecs = PayloadCodecs::default();
        codecs.register(Arc::new(ReverseCodec));
        codecs.register(Arc::new(FailingCodec));
        codecs
    }

    /// Builds a well-formed codec envelope for `plain` under `codec_id`,
    /// using `ReverseCodec`'s byte-reversal for the ciphertext.
    fn reverse_envelope(plain: &Value) -> Value {
        let mut bytes = serde_json::to_vec(plain).expect("serialize plain");
        bytes.reverse();
        serde_json::json!({
            "_harvest_codec_envelope": 1,
            "codec_id": "reverse",
            "data": base64::engine::general_purpose::STANDARD.encode(bytes),
        })
    }

    /// An envelope naming a codec that is not registered anywhere.
    fn unknown_codec_envelope() -> Value {
        serde_json::json!({
            "_harvest_codec_envelope": 1,
            "codec_id": "kms-rotated-away",
            "data": "e30=",
        })
    }

    #[test]
    fn decode_value_lossy_decodes_envelope_in_place() {
        let codecs = lossy_test_codecs();
        let plain = serde_json::json!({"user": "alice", "ssn": "s3cret-pii"});
        let mut value = serde_json::json!({
            "input": reverse_envelope(&plain),
            "meta": "untouched",
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(value["input"], plain, "envelope must decode in place");
        assert_eq!(value["meta"], "untouched");
        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 1,
                failed: 0
            }
        );
        assert!(outcome.touched());
    }

    #[test]
    fn decode_value_lossy_identity_envelope_round_trips() {
        // The identity codec is always registered, so an identity envelope
        // (written by a future/foreign path) must round-trip on read.
        let codecs = PayloadCodecs::default();
        let plain = serde_json::json!({"n": 42});
        let raw = serde_json::to_vec(&plain).unwrap();
        let mut value = serde_json::json!({
            "output": {
                "_harvest_codec_envelope": 1,
                "codec_id": "identity",
                "data": base64::engine::general_purpose::STANDARD.encode(raw),
            }
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(value["output"], plain);
        assert_eq!(outcome.decoded, 1);
        assert_eq!(outcome.failed, 0);
    }

    #[test]
    fn decode_value_lossy_unknown_codec_id_yields_undecodable_marker_not_error() {
        let codecs = lossy_test_codecs();
        let mut value = serde_json::json!({"input": unknown_codec_envelope()});

        // Infallible by signature: no Result to unwrap.
        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 0,
                failed: 1
            }
        );
        let marker = &value["input"][UNDECODABLE_MARKER_KEY];
        assert_eq!(marker["codec_id"], "kms-rotated-away");
        assert_eq!(marker["reason"], UNDECODABLE_REASON_UNKNOWN_CODEC);
    }

    #[test]
    fn decode_value_lossy_nested_envelope_with_unregistered_key_yields_marker() {
        // The lossy path must degrade a nested envelope exactly like a flat
        // one -- an unrecognized `kid` is a key miss, not a codec miss.
        let codecs = lossy_test_codecs();
        let mut value = serde_json::json!({
            "input": {
                CODEC_ENVELOPE_KEY: {
                    "codec_id": "reverse",
                    CODEC_ENVELOPE_KID_KEY: "retired-key",
                    "data": "AAAA",
                }
            }
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 0,
                failed: 1
            }
        );
        let marker = &value["input"][UNDECODABLE_MARKER_KEY];
        assert_eq!(marker["codec_id"], "reverse");
        assert_eq!(marker["reason"], UNDECODABLE_REASON_UNKNOWN_KEY);
    }

    #[test]
    fn decode_value_lossy_bad_base64_yields_marker() {
        let codecs = lossy_test_codecs();
        let mut value = serde_json::json!({
            "input": {
                "_harvest_codec_envelope": 1,
                "codec_id": "reverse",
                "data": "!!!not-base64!!!",
            }
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(outcome.failed, 1);
        assert_eq!(outcome.decoded, 0);
        let marker = &value["input"][UNDECODABLE_MARKER_KEY];
        assert_eq!(marker["codec_id"], "reverse");
        assert_eq!(marker["reason"], UNDECODABLE_REASON_INVALID_BASE64);
    }

    #[test]
    fn decode_value_lossy_codec_decode_failure_yields_marker() {
        let codecs = lossy_test_codecs();
        let ciphertext_b64 = base64::engine::general_purpose::STANDARD.encode(b"ciphertext-bytes");
        let mut value = serde_json::json!({
            "input": {
                "_harvest_codec_envelope": 1,
                "codec_id": "failing",
                "data": ciphertext_b64,
            }
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(outcome.failed, 1);
        let marker = &value["input"][UNDECODABLE_MARKER_KEY];
        assert_eq!(marker["codec_id"], "failing");
        assert_eq!(marker["reason"], UNDECODABLE_REASON_CODEC_ERROR);
        // The marker must never echo the ciphertext (or the codec's own error
        // text, which could carry key material) back to the caller.
        let serialized = serde_json::to_string(&value).unwrap();
        assert!(
            !serialized.contains(&ciphertext_b64),
            "marker must not echo ciphertext: {serialized}"
        );
        assert!(
            !serialized.contains("simulated bad key"),
            "marker must not embed codec error text: {serialized}"
        );
    }

    #[test]
    fn decode_value_lossy_invalid_decoded_json_yields_marker() {
        // ReverseCodec decodes fine, but the plaintext bytes are not JSON.
        let codecs = lossy_test_codecs();
        let mut bytes = b"this is not json".to_vec();
        bytes.reverse();
        let mut value = serde_json::json!({
            "output": {
                "_harvest_codec_envelope": 1,
                "codec_id": "reverse",
                "data": base64::engine::general_purpose::STANDARD.encode(bytes),
            }
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(outcome.failed, 1);
        let marker = &value["output"][UNDECODABLE_MARKER_KEY];
        assert_eq!(marker["reason"], UNDECODABLE_REASON_INVALID_JSON);
    }

    #[test]
    fn decode_value_lossy_non_envelope_values_pass_through_untouched() {
        let codecs = lossy_test_codecs();
        let mut value = serde_json::json!({
            "string": "plain",
            "number": 42,
            "bool": true,
            "null": null,
            "array": [1, {"nested": "obj"}, [2, 3]],
            "object": {"deep": {"deeper": {"leaf": "x"}}},
        });
        let pristine = value.clone();

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(value, pristine, "non-envelope JSON must be byte-identical");
        assert_eq!(outcome, LossyDecodeOutcome::default());
        assert!(!outcome.touched());
    }

    #[test]
    fn decode_value_lossy_ignores_offload_envelope() {
        // The claim-check reference envelope (issue #524) has a different
        // discriminator key — it must pass through untouched.
        let codecs = lossy_test_codecs();
        let mut value = serde_json::json!({
            "output": {
                "_harvest_offload_envelope": 1,
                "store_id": "s3-main",
                "key": "blob/abc",
                "len": 2048,
                "checksum": "deadbeef",
            }
        });
        let pristine = value.clone();

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(value, pristine);
        assert_eq!(outcome, LossyDecodeOutcome::default());
    }

    #[test]
    fn decode_value_lossy_ignores_erasure_tombstone() {
        // The PII-erasure tombstone (issue #495) must pass through untouched.
        let codecs = lossy_test_codecs();
        let mut value = serde_json::json!({"input": {"_harvest_erased": true}});
        let pristine = value.clone();

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(value, pristine);
        assert_eq!(outcome, LossyDecodeOutcome::default());
    }

    #[test]
    fn decode_value_lossy_ignores_non_envelope_object_with_codec_id_key() {
        // Same semantics as the strict decoder: business data that happens to
        // carry a `codec_id` field is not an envelope.
        let codecs = lossy_test_codecs();
        let mut value = serde_json::json!({
            "output": {"codec_id": "business-field", "value": 1}
        });
        let pristine = value.clone();

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(value, pristine);
        assert_eq!(outcome, LossyDecodeOutcome::default());
    }

    #[test]
    fn decode_value_lossy_passes_through_malformed_envelope_variants() {
        // Near-envelopes must pass through untouched (same tolerance as the
        // strict `decode_payload`), never decode and never mark.
        let codecs = lossy_test_codecs();
        let malformed = [
            // Wrong version.
            serde_json::json!({
                "_harvest_codec_envelope": 2,
                "codec_id": "reverse",
                "data": "e30=",
            }),
            // Four keys.
            serde_json::json!({
                "_harvest_codec_envelope": 1,
                "codec_id": "reverse",
                "data": "e30=",
                "extra": true,
            }),
            // Non-string data.
            serde_json::json!({
                "_harvest_codec_envelope": 1,
                "codec_id": "reverse",
                "data": 42,
            }),
            // Non-string codec_id.
            serde_json::json!({
                "_harvest_codec_envelope": 1,
                "codec_id": 7,
                "data": "e30=",
            }),
            // Missing data field entirely (only 2 keys).
            serde_json::json!({
                "_harvest_codec_envelope": 1,
                "codec_id": "reverse",
            }),
        ];

        for near_envelope in malformed {
            let mut value = serde_json::json!({"input": near_envelope});
            let pristine = value.clone();
            let outcome = codecs.decode_value_lossy(&mut value);
            assert_eq!(value, pristine, "malformed variant must pass through");
            assert_eq!(outcome, LossyDecodeOutcome::default());
        }
    }

    #[test]
    fn decode_value_lossy_does_not_rescan_decoded_plaintext_for_envelopes() {
        // Single-pass rule: decoded plaintext that is itself envelope-shaped
        // (business data, or a frozen last_completion_result copy) must be
        // preserved verbatim. It is never decoded a second time, never marked.
        let codecs = lossy_test_codecs();
        let envelope_shaped_plaintext = unknown_codec_envelope();
        let mut value = serde_json::json!({
            "output": reverse_envelope(&envelope_shaped_plaintext),
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(
            value["output"], envelope_shaped_plaintext,
            "decoded plaintext must be preserved as data, not re-scanned"
        );
        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 1,
                failed: 0
            }
        );
    }

    #[test]
    fn decode_value_lossy_recurses_into_arrays_and_nested_objects() {
        let codecs = lossy_test_codecs();
        let plain_a = serde_json::json!("alpha");
        let plain_b = serde_json::json!({"b": 2});
        let plain_c = serde_json::json!([3, 3, 3]);
        let mut value = serde_json::json!({
            "events": [
                {"data": {"input": reverse_envelope(&plain_a)}},
                {"data": {"output": reverse_envelope(&plain_b)}},
            ],
            "nested": {"deep": [reverse_envelope(&plain_c)]},
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(value["events"][0]["data"]["input"], plain_a);
        assert_eq!(value["events"][1]["data"]["output"], plain_b);
        assert_eq!(value["nested"]["deep"][0], plain_c);
        assert_eq!(outcome.decoded, 3);
        assert_eq!(outcome.failed, 0);
    }

    #[test]
    fn decode_value_lossy_mixed_good_and_bad_envelopes_decodes_good_marks_bad() {
        // The per-field tolerance AC: one bad envelope never poisons its
        // siblings — the good field decodes, the bad one degrades to a marker.
        let codecs = lossy_test_codecs();
        let plain = serde_json::json!({"ok": true});
        let mut value = serde_json::json!({
            "good": reverse_envelope(&plain),
            "bad": unknown_codec_envelope(),
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(value["good"], plain);
        assert_eq!(
            value["bad"][UNDECODABLE_MARKER_KEY]["reason"],
            UNDECODABLE_REASON_UNKNOWN_CODEC
        );
        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 1,
                failed: 1
            }
        );
    }

    #[test]
    fn decode_value_lossy_counts_decoded_and_failed_fields() {
        let codecs = lossy_test_codecs();
        let mut value = serde_json::json!({
            "a": reverse_envelope(&serde_json::json!(1)),
            "b": reverse_envelope(&serde_json::json!(2)),
            "c": reverse_envelope(&serde_json::json!(3)),
            "d": unknown_codec_envelope(),
            "e": unknown_codec_envelope(),
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 3,
                failed: 2
            }
        );
    }

    #[test]
    fn decode_error_string_lossy_decodes_stringified_envelope() {
        // TEXT error columns can carry a serialized envelope. A decoded
        // string plain payload is returned unwrapped (the original error was
        // a plain string before encoding).
        let codecs = lossy_test_codecs();
        let envelope = reverse_envelope(&serde_json::json!("boom"));
        let raw = serde_json::to_string(&envelope).unwrap();

        let (decoded, outcome) = codecs.decode_error_string_lossy(&raw);

        assert_eq!(decoded.as_deref(), Some("boom"));
        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 1,
                failed: 0
            }
        );
    }

    #[test]
    fn decode_error_string_lossy_leaves_plain_error_text_untouched() {
        let codecs = lossy_test_codecs();

        let (decoded, outcome) =
            codecs.decode_error_string_lossy("activity failed: connection refused");

        assert_eq!(decoded, None, "plain error text must be left untouched");
        assert_eq!(outcome, LossyDecodeOutcome::default());
    }

    #[test]
    fn decode_error_string_lossy_leaves_non_envelope_json_untouched() {
        let codecs = lossy_test_codecs();

        let (decoded, outcome) =
            codecs.decode_error_string_lossy(r#"{"code": 500, "message": "downstream"}"#);

        assert_eq!(
            decoded, None,
            "JSON that is not exactly a codec envelope must be left untouched"
        );
        assert_eq!(outcome, LossyDecodeOutcome::default());
    }

    #[test]
    fn decode_error_string_lossy_failure_returns_serialized_marker() {
        // The fourth branch: the raw string IS exactly a serialized envelope,
        // but the codec's decode fails. The response copy gets the marker
        // serialized to a string, counted as `failed: 1`. Neither the
        // ciphertext nor the codec's own error text is echoed.
        let codecs = lossy_test_codecs();
        let ciphertext_b64 = base64::engine::general_purpose::STANDARD.encode(b"opaque-bytes");
        let raw = serde_json::to_string(&serde_json::json!({
            "_harvest_codec_envelope": 1,
            "codec_id": "failing",
            "data": ciphertext_b64,
        }))
        .unwrap();

        let (rewritten, outcome) = codecs.decode_error_string_lossy(&raw);

        let rewritten = rewritten.expect("a failed decode must rewrite to the marker string");
        let marker: Value = serde_json::from_str(&rewritten).expect("marker string is JSON");
        assert_eq!(
            marker,
            undecodable_marker("failing", UNDECODABLE_REASON_CODEC_ERROR)
        );
        assert!(
            !rewritten.contains(&ciphertext_b64) && !rewritten.contains("simulated bad key"),
            "neither ciphertext nor codec error text may be echoed: {rewritten}"
        );
        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 0,
                failed: 1
            }
        );
    }

    #[test]
    fn decode_error_string_lossy_serializes_non_string_decoded_json() {
        // The doc-comment contract: a decoded plain string comes back
        // unwrapped, but any other decoded JSON is returned serialized.
        let codecs = lossy_test_codecs();
        let envelope = reverse_envelope(&serde_json::json!({"code": 500}));
        let raw = serde_json::to_string(&envelope).unwrap();

        let (rewritten, outcome) = codecs.decode_error_string_lossy(&raw);

        assert_eq!(
            rewritten.as_deref(),
            Some(r#"{"code":500}"#),
            "non-string decoded JSON must be returned compact-serialized"
        );
        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 1,
                failed: 0
            }
        );
    }

    #[test]
    fn decode_value_lossy_transforms_envelope_shaped_business_plaintext() {
        // Known limit (documented in docs/operations/read-path-decode.md):
        // envelopes are purely self-describing. Business data can be stored as
        // plaintext (identity write path) and be byte-for-byte a codec
        // envelope, at any nesting depth. It is then indistinguishable from a
        // real envelope, and the walk DOES transform it. It is decoded when
        // its codec_id is registered, and replaced with a marker when not.
        let codecs = lossy_test_codecs();
        let mut value = serde_json::json!({
            "batch": [
                {"business": reverse_envelope(&serde_json::json!({"n": 1}))},
                {"business": unknown_codec_envelope()},
            ]
        });

        let outcome = codecs.decode_value_lossy(&mut value);

        assert_eq!(
            value["batch"][0]["business"],
            serde_json::json!({"n": 1}),
            "registered codec_id ⇒ decoded even though it was business data"
        );
        assert_eq!(
            value["batch"][1]["business"],
            undecodable_marker("kms-rotated-away", UNDECODABLE_REASON_UNKNOWN_CODEC),
            "unregistered codec_id ⇒ the business object degrades to a marker"
        );
        assert_eq!(
            outcome,
            LossyDecodeOutcome {
                decoded: 1,
                failed: 1
            }
        );
    }

    #[test]
    fn undecodable_marker_shape_and_reasons_are_stable() {
        // Pins the marker key, the exact marker shape, and the four bounded
        // reason strings — the operator-facing degrade contract (issue #608).
        assert_eq!(UNDECODABLE_MARKER_KEY, "_harvest_undecodable");
        assert_eq!(UNDECODABLE_REASON_UNKNOWN_CODEC, "unknown_codec");
        assert_eq!(UNDECODABLE_REASON_INVALID_BASE64, "invalid_base64");
        assert_eq!(UNDECODABLE_REASON_CODEC_ERROR, "codec_error");
        assert_eq!(UNDECODABLE_REASON_INVALID_JSON, "invalid_json");

        let marker = undecodable_marker("kms-v1", UNDECODABLE_REASON_CODEC_ERROR);
        assert_eq!(
            marker,
            serde_json::json!({
                UNDECODABLE_MARKER_KEY: {
                    "codec_id": "kms-v1",
                    "reason": "codec_error",
                }
            })
        );
    }

    #[test]
    fn lossy_decode_outcome_merged_and_touched_semantics() {
        let zero = LossyDecodeOutcome::default();
        assert!(!zero.touched());

        let decoded_only = LossyDecodeOutcome {
            decoded: 2,
            failed: 0,
        };
        assert!(decoded_only.touched());

        let failed_only = LossyDecodeOutcome {
            decoded: 0,
            failed: 1,
        };
        assert!(failed_only.touched(), "a marked field is still a touch");

        let merged = decoded_only.merged(failed_only);
        assert_eq!(
            merged,
            LossyDecodeOutcome {
                decoded: 2,
                failed: 1
            }
        );
        assert_eq!(zero.merged(zero), zero);
    }

    // ── issue #948: keyed codecs / key rotation ───────────────────────────

    /// A second "encryption key" for the same logical codec. Rotation means
    /// two codecs with the SAME `codec_id` and different key material. That
    /// is precisely why a key id cannot be folded into `codec_id`.
    #[derive(Debug)]
    struct XorCodec(u8);

    impl PayloadCodec for XorCodec {
        fn codec_id(&self) -> &'static str {
            "xor"
        }
        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(raw.iter().map(|b| b ^ self.0).collect())
        }
        fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(encoded.iter().map(|b| b ^ self.0).collect())
        }
    }

    fn started(input: Value) -> crate::event::WorkflowEvent {
        crate::event::WorkflowEvent::WorkflowStarted {
            input,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }
    }

    #[test]
    fn envelope_carries_kid_once_a_non_legacy_key_is_active() {
        // AC1: the envelope carries a key id alongside the discriminator.
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k2", Arc::new(XorCodec(0x5a)))
            .expect("register");

        let encoded = codecs
            .encode_event(&started(json!({"user": "alice"})))
            .expect("encode");
        let env = &encoded["data"]["input"];
        assert_eq!(
            env[CODEC_ENVELOPE_KEY], CODEC_ENVELOPE_VERSION_KEYED,
            "a keyed envelope declares its own version, so it can never be confused with a \
             four-key version-1 value that a prior release would have stored as plaintext"
        );
        assert_eq!(env["codec_id"], "xor");
        assert_eq!(env[CODEC_ENVELOPE_KID_KEY], "k2");
    }

    #[test]
    fn envelope_omits_kid_while_the_legacy_key_is_active() {
        // AC1 (back-compat half): an un-rotated deployment's stored bytes are
        // byte-identical to pre-#948 — the three-key envelope is the canonical
        // spelling of "kid == CODEC_LEGACY_KEY_ID".
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(Arc::new(ReverseCodec));

        let encoded = codecs
            .encode_event(&started(json!({"user": "alice"})))
            .expect("encode");
        let env = encoded["data"]["input"].as_object().expect("object");
        assert_eq!(env.len(), 3, "no `kid` key is written: {env:?}");
        assert!(!env.contains_key(CODEC_ENVELOPE_KID_KEY));
        assert_eq!(
            env[CODEC_ENVELOPE_KEY], CODEC_ENVELOPE_VERSION_LEGACY,
            "and the discriminator is unchanged, so the bytes match pre-#948 exactly"
        );
    }

    #[test]
    fn kidless_envelope_resolves_to_the_legacy_key_id() {
        // AC1: pre-upgrade rows (no `kid`) decode unchanged, resolving to the
        // designated legacy key id.
        let writer = PayloadCodecs::default();
        writer
            .register_key(CODEC_LEGACY_KEY_ID, Arc::new(XorCodec(0x11)))
            .expect("register");
        let encoded = writer
            .encode_event(&started(json!({"n": 1})))
            .expect("encode");
        assert!(
            encoded["data"]["input"]
                .get(CODEC_ENVELOPE_KID_KEY)
                .is_none(),
            "legacy-active writes stay kid-less"
        );

        // A reader that only knows the legacy key still decodes it.
        let reader = PayloadCodecs::default();
        reader
            .register_key(CODEC_LEGACY_KEY_ID, Arc::new(XorCodec(0x11)))
            .expect("register");
        let decoded = reader.decode_event(encoded).expect("decode");
        match decoded {
            crate::event::WorkflowEvent::WorkflowStarted { input, .. } => {
                assert_eq!(input, json!({"n": 1}));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn decode_resolves_any_registered_key_by_id() {
        // AC3: a mixed-key history replays transparently.
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(XorCodec(0x01)))
            .expect("register k1");
        let under_k1 = codecs
            .encode_event(&started(json!({"v": "one"})))
            .expect("encode k1");

        codecs
            .register_key("k2", Arc::new(XorCodec(0x02)))
            .expect("register k2");
        codecs.set_active_key("k2").expect("activate k2");
        let under_k2 = codecs
            .encode_event(&started(json!({"v": "two"})))
            .expect("encode k2");

        assert_eq!(under_k1["data"]["input"][CODEC_ENVELOPE_KID_KEY], "k1");
        assert_eq!(under_k2["data"]["input"][CODEC_ENVELOPE_KID_KEY], "k2");

        for (encoded, expected) in [(under_k1, "one"), (under_k2, "two")] {
            match codecs.decode_event(encoded).expect("decode") {
                crate::event::WorkflowEvent::WorkflowStarted { input, .. } => {
                    assert_eq!(input, json!({ "v": expected }));
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }
    }

    #[test]
    fn active_key_flip_is_observed_by_registry_clones() {
        // AC2: no restart-ordering window. A clone taken BEFORE the flip (the
        // shape every worker/store call site holds) must encrypt under the new
        // key immediately after the flip is acknowledged.
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(XorCodec(0x01)))
            .expect("register k1");
        codecs
            .register_key("k2", Arc::new(XorCodec(0x02)))
            .expect("register k2");

        let captured_at_boot = codecs.clone();
        assert_eq!(captured_at_boot.active_key_id(), "k1");

        codecs.set_active_key("k2").expect("activate k2");

        assert_eq!(captured_at_boot.active_key_id(), "k2");
        let encoded = captured_at_boot
            .encode_event(&started(json!({"after": "flip"})))
            .expect("encode");
        assert_eq!(encoded["data"]["input"][CODEC_ENVELOPE_KID_KEY], "k2");
    }

    #[test]
    fn exactly_one_key_is_active_and_activation_requires_registration() {
        let codecs = PayloadCodecs::default();
        assert_eq!(
            codecs.active_key_id(),
            CODEC_LEGACY_KEY_ID,
            "an unconfigured registry is on the legacy key"
        );
        assert_eq!(codecs.registered_key_ids(), [] as [std::string::String; 0]);

        codecs
            .register_key("k1", Arc::new(XorCodec(1)))
            .expect("register k1");
        codecs
            .register_key("k2", Arc::new(XorCodec(2)))
            .expect("register k2");
        assert_eq!(
            codecs.registered_key_ids(),
            vec!["k1".to_string(), "k2".to_string()]
        );
        assert_eq!(
            codecs.active_key_id(),
            "k1",
            "first registered key is active"
        );

        let err = codecs
            .set_active_key("nope")
            .expect_err("unregistered key must be refused");
        assert!(err.to_string().contains("nope"), "{err}");
        assert_eq!(
            codecs.active_key_id(),
            "k1",
            "a refused flip must not change the active key"
        );
    }

    #[test]
    fn register_key_rejects_malformed_key_ids() {
        let codecs = PayloadCodecs::default();
        for bad in [
            "",
            " ",
            "has space",
            "emoji-🔑",
            &"x".repeat(MAX_CODEC_KEY_ID_BYTES + 1),
        ] {
            assert!(
                codecs.register_key(bad, Arc::new(XorCodec(1))).is_err(),
                "key id {bad:?} must be refused"
            );
        }
        codecs
            .register_key("2026-q3.rotation:a_b", Arc::new(XorCodec(1)))
            .expect("sane id");
    }

    #[test]
    fn strict_decode_of_an_unknown_kid_is_a_typed_error() {
        let writer = PayloadCodecs::default();
        writer
            .register_key("k9", Arc::new(XorCodec(9)))
            .expect("register");
        let encoded = writer
            .encode_event(&started(json!({"a": 1})))
            .expect("encode");

        let reader = PayloadCodecs::default();
        reader
            .register_key("k1", Arc::new(XorCodec(1)))
            .expect("register");
        let err = reader
            .decode_event(encoded)
            .expect_err("unknown kid must fail closed");
        match err {
            HarvestError::UnknownCodecKey { key_id, codec_id } => {
                assert_eq!(key_id, "k9");
                assert_eq!(codec_id, "xor");
            }
            other => panic!("expected UnknownCodecKey, got {other:?}"),
        }
    }

    #[test]
    fn lossy_decode_of_an_unknown_kid_is_a_bounded_marker() {
        let writer = PayloadCodecs::default();
        writer
            .register_key("k9", Arc::new(XorCodec(9)))
            .expect("register");
        let mut encoded = writer
            .encode_event(&started(json!({"a": 1})))
            .expect("encode");

        let reader = PayloadCodecs::default();
        let outcome = reader.decode_value_lossy(&mut encoded);
        assert_eq!(outcome.failed, 1);
        assert_eq!(
            encoded["data"]["input"][UNDECODABLE_MARKER_KEY]["reason"],
            UNDECODABLE_REASON_UNKNOWN_KEY
        );
    }

    #[test]
    fn a_four_key_version_1_payload_is_still_plaintext() {
        // The regression this envelope versioning exists to prevent. Pre-#948
        // the parser required EXACTLY three keys. So on an identity deployment,
        // business data of this exact shape was stored, and read back,
        // verbatim. Widening version 1 to accept a fourth `kid` key would have
        // turned that plaintext into a decode target. A strict read would fail
        // with `UnknownCodecKey` where it used to pass through. With a matching
        // key registered, the sweep would decode and rewrite data that was
        // never ciphertext.
        let business_data = json!({
            CODEC_ENVELOPE_KEY: CODEC_ENVELOPE_VERSION_LEGACY,
            "codec_id": "xor",
            "data": "AAAA",
            CODEC_ENVELOPE_KID_KEY: "k1",
        });
        assert!(!is_codec_envelope(&business_data));

        // And it survives a real decode untouched, on a registry that HAS `k1`.
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(XorCodec(0x11)))
            .expect("register k1");
        assert_eq!(
            codecs
                .decode_payload(&business_data)
                .expect("must not error"),
            business_data,
            "previously-valid four-key plaintext must pass through verbatim"
        );

        // The mirror case: version 2 with only three keys is not an envelope
        // either.
        assert!(!is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: CODEC_ENVELOPE_VERSION_KEYED,
            "codec_id": "xor",
            "data": "AAAA",
        })));
        // Nor is an unknown version.
        assert!(!is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: 3,
            "codec_id": "xor",
            "data": "AAAA",
        })));
    }

    #[test]
    fn a_flat_envelope_shaped_plaintext_is_escaped_on_encode_and_round_trips() {
        // Issue #1253's acceptance criterion, going forward: business data
        // shaped like an envelope is never classified as ciphertext, by
        // construction. This runs the value through the CURRENT
        // `encode_payload` (identity codec, no rotation configured), then
        // reads it back. It must round-trip byte-identical.
        //
        // A row genuinely written by pre-#1253 code, with no escape
        // wrapper, still collides on read. That residual risk is
        // unavoidable, documented in ADR-0003 and `codec_envelope_parts`'
        // doc. This test is about what THIS version writes from here on.
        //
        // This shape -- four keys, discriminator `2`, a valid `kid` -- is
        // EXACTLY the version-2 envelope shape. `is_codec_envelope` says so
        // correctly below; that coincidence is the whole collision issue
        // #1253 reports. Before this fix, `encode_payload`'s identity fast
        // path stored such a value completely unchanged, ambiguous forever
        // after. Any later read had no way to tell it apart from a real
        // version-2 envelope.
        let business_data = json!({
            CODEC_ENVELOPE_KEY: CODEC_ENVELOPE_VERSION_KEYED,
            "codec_id": "xor",
            "data": "AAAA",
            CODEC_ENVELOPE_KID_KEY: "k1",
        });
        assert!(
            is_codec_envelope(&business_data),
            "sanity: this business value coincidentally matches the flat version-2 shape -- \
             that ambiguity is exactly what this test exercises"
        );

        let codecs = PayloadCodecs::default();
        let stored = codecs
            .encode_payload(&business_data)
            .expect("encode must not error");

        assert_ne!(
            stored, business_data,
            "colliding plaintext must not be stored byte-for-byte verbatim: {stored}"
        );
        assert_eq!(
            stored[CODEC_ENVELOPE_KEY]["codec_id"], "identity",
            "escaped via the identity codec, since no real codec is configured: {stored}"
        );

        let read_back = codecs
            .decode_payload(&stored)
            .expect("decode must not error");
        assert_eq!(
            read_back, business_data,
            "the original business value round-trips byte-identical, never garbled or rejected \
             as ciphertext"
        );
    }

    #[test]
    fn a_nested_envelope_shaped_plaintext_is_also_escaped_on_encode() {
        // The same collision, but shaped like the CURRENT nested envelope
        // (issue #1253) rather than a legacy flat one. This proves the
        // escape guard checks every recognized shape, not just the ones it
        // replaces.
        let business_data = json!({
            CODEC_ENVELOPE_KEY: {
                "codec_id": "evil",
                "data": "whatever a caller might legitimately name these fields",
            }
        });
        assert!(
            is_codec_envelope(&business_data),
            "sanity: this IS envelope-shaped"
        );

        let codecs = PayloadCodecs::default();
        let stored = codecs
            .encode_payload(&business_data)
            .expect("encode must not error");
        assert_ne!(
            stored, business_data,
            "must be escaped one level deeper, not stored as-is: {stored}"
        );

        let read_back = codecs
            .decode_payload(&stored)
            .expect("decode must not error");
        assert_eq!(read_back, business_data);
    }

    #[test]
    fn a_descendant_envelope_shaped_field_is_also_escaped_on_encode() {
        // Issue #1253: the escape guard must match every depth
        // `decode_value_lossy` recurses into, not only the payload root.
        // An ordinary object whose CHILD happens to be envelope-shaped is
        // exactly as dangerous as the root being envelope-shaped. A lossy
        // read would decode or mark that child as if it were real
        // ciphertext.
        let business_data = json!({
            "note": "ordinary field",
            "child": {
                CODEC_ENVELOPE_KEY: {"codec_id": "evil", "data": "not really ciphertext"},
            },
        });
        assert!(
            !is_codec_envelope(&business_data),
            "sanity: the ROOT is not envelope-shaped, only a descendant is"
        );

        let codecs = PayloadCodecs::default();
        let mut stored = codecs
            .encode_payload(&business_data)
            .expect("encode must not error");
        assert_ne!(
            stored, business_data,
            "a descendant collision must escape the whole field, not just its own subtree: \
             {stored}"
        );

        let read_back = codecs
            .decode_payload(&stored)
            .expect("decode must not error");
        assert_eq!(
            read_back, business_data,
            "the original business value, descendant and all, round-trips byte-identical"
        );

        // The lossy decoder must agree: it decodes the escape wrapper once,
        // at the root, and never re-examines the recovered descendant.
        let outcome = codecs.decode_value_lossy(&mut stored);
        assert_eq!(
            outcome.decoded, 1,
            "one envelope decoded, the escape wrapper"
        );
        assert_eq!(outcome.failed, 0);
        assert_eq!(stored, business_data);
    }

    #[test]
    fn ordinary_identity_payloads_are_unaffected_by_the_escape_guard() {
        // The overwhelmingly common case: a non-colliding value under the
        // identity codec must still be stored completely unchanged, with no
        // envelope at all. The escape guard must not widen its own footprint
        // beyond the exact shapes `codec_envelope_parts` recognizes.
        let codecs = PayloadCodecs::default();
        for ordinary in [
            json!({"user": "alice", "amount": 42}),
            json!({"codec_id": "not-an-envelope-without-the-marker-key"}),
            json!(["a", "list", "of", "things"]),
            json!("a bare string"),
            Value::Null,
        ] {
            let stored = codecs.encode_payload(&ordinary).expect("encode");
            assert_eq!(
                stored, ordinary,
                "non-colliding identity payloads must be stored verbatim: {ordinary}"
            );
        }
    }

    #[test]
    fn codec_envelope_parts_recognizes_the_nested_shape() {
        // Direct coverage of the new branch in `codec_envelope_parts`,
        // mirroring the existing near-envelope strictness tests for the
        // legacy flat shapes.
        assert!(is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: {"codec_id": "aes", "data": "AAAA"}
        })));
        assert!(is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: {"codec_id": "aes", "data": "AAAA", CODEC_ENVELOPE_KID_KEY: "k1"}
        })));
        // A sibling key alongside the marker breaks the one-key guarantee.
        assert!(!is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: {"codec_id": "aes", "data": "AAAA"},
            "something_else": true,
        })));
        // Wrong field count inside the nested object.
        assert!(!is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: {"codec_id": "aes", "data": "AAAA", "extra": 1}
        })));
        assert!(!is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: {"codec_id": "aes"}
        })));
        // Malformed kid, same rule as the flat shape.
        assert!(!is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: {"codec_id": "aes", "data": "AAAA", CODEC_ENVELOPE_KID_KEY: 7}
        })));
        assert!(!is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: {"codec_id": "aes", "data": "AAAA", CODEC_ENVELOPE_KID_KEY: "has space"}
        })));
        for bad in ["", &"k".repeat(MAX_CODEC_KEY_ID_BYTES + 1)] {
            assert!(
                !is_codec_envelope(&json!({
                    CODEC_ENVELOPE_KEY: {"codec_id": "aes", "data": "AAAA", CODEC_ENVELOPE_KID_KEY: bad}
                })),
                "kid {bad:?} must not be accepted from storage"
            );
        }
        // Non-string codec_id / data.
        assert!(!is_codec_envelope(&json!({
            CODEC_ENVELOPE_KEY: {"codec_id": 1, "data": "AAAA"}
        })));
    }

    #[test]
    fn a_real_codec_without_rotation_still_writes_the_legacy_flat_shape() {
        // Scoping check: this fix must not change stored bytes for the vast
        // majority of deployments that were never at risk of the collision.
        // That is a single non-identity codec, no key rotation ever
        // configured. Only the rare escape case ever produces the new
        // nested shape -- a genuinely rotated key still writes flat too.
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(Arc::new(ReverseCodec));
        let encoded = codecs
            .encode_event(&started(json!({"user": "alice"})))
            .expect("encode");
        let field = encoded["data"]["input"].as_object().expect("object");
        assert_eq!(
            field.len(),
            3,
            "an un-rotated real codec keeps writing the pre-#948 three-key shape: {field:?}"
        );
        assert_eq!(field[CODEC_ENVELOPE_KEY], CODEC_ENVELOPE_VERSION_LEGACY);
    }

    #[test]
    fn a_malformed_kid_in_stored_bytes_is_not_an_envelope() {
        // A `kid` read back out of storage is untrusted. On an identity
        // deployment a caller's workflow input is stored verbatim. So crafted
        // input must not be able to inject an unbounded key id into the
        // rotation census, the admin response, or the sweep's logs.
        for bad in ["has space", &"A".repeat(MAX_CODEC_KEY_ID_BYTES + 1), ""] {
            assert!(
                !is_codec_envelope(&json!({
                    CODEC_ENVELOPE_KEY: CODEC_ENVELOPE_VERSION_KEYED,
                    "codec_id": "xor",
                    "data": "AAAA",
                    CODEC_ENVELOPE_KID_KEY: bad,
                })),
                "kid {bad:?} must not be accepted from storage"
            );
        }
    }

    #[test]
    fn a_kidless_envelope_prefers_the_codec_it_actually_names() {
        // Kid-less history can span several codec ids -- an embedder who
        // migrated "reverse" to "xor" before rotation existed has both in the
        // codec_id map. Registering the CURRENT pre-rotation codec under
        // `legacy` must not make it win for envelopes naming the other one.
        // That decodes with the wrong algorithm and key. An unauthenticated
        // codec returns plausible-but-wrong bytes instead of failing. The sweep
        // would then re-encrypt them under the active key, which destroys the
        // payload permanently.
        let mut writer = PayloadCodecs::default();
        writer.set_default(Arc::new(ReverseCodec));
        let old_history = writer
            .encode_event(&started(json!({"era": "reverse"})))
            .expect("encode under the older codec");
        assert_eq!(old_history["data"]["input"]["codec_id"], "reverse");

        // The reader: "reverse" still registered by codec_id, and the CURRENT
        // pre-rotation codec ("xor") registered under the legacy key id.
        let mut codecs = PayloadCodecs::default();
        codecs.register(Arc::new(ReverseCodec));
        codecs
            .register_key(CODEC_LEGACY_KEY_ID, Arc::new(XorCodec(0x11)))
            .expect("register legacy");

        match codecs.decode_event(old_history).expect("decode") {
            crate::event::WorkflowEvent::WorkflowStarted { input, .. } => {
                assert_eq!(
                    input,
                    json!({"era": "reverse"}),
                    "a kid-less envelope must be decoded by the codec it NAMES, not by \
                     whatever happens to sit under the legacy key id"
                );
            }
            other => panic!("unexpected event: {other:?}"),
        }

        // And the legacy entry still wins when it IS the named codec.
        let legacy_history = {
            let w = PayloadCodecs::default();
            w.register_key(CODEC_LEGACY_KEY_ID, Arc::new(XorCodec(0x11)))
                .expect("register legacy");
            w.encode_event(&started(json!({"era": "xor"})))
                .expect("encode")
        };
        assert_eq!(legacy_history["data"]["input"]["codec_id"], "xor");
        match codecs.decode_event(legacy_history).expect("decode") {
            crate::event::WorkflowEvent::WorkflowStarted { input, .. } => {
                assert_eq!(input, json!({"era": "xor"}));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn key_registration_is_immutable() {
        // Silently replacing a registered key id would destroy the only decoder
        // for every stored envelope bearing that `kid`. The sweep could not
        // repair them, because it sees the key id as already active and skips.
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(XorCodec(0x11)))
            .expect("first registration");

        let err = codecs
            .register_key("k1", Arc::new(XorCodec(0x99)))
            .expect_err("re-registering an existing key id must be refused");
        assert!(err.to_string().contains("already registered"), "{err}");

        // The original codec is still the one installed.
        let encoded = codecs
            .encode_event(&started(json!({"a": 1})))
            .expect("encode");
        match codecs.decode_event(encoded).expect("decode") {
            crate::event::WorkflowEvent::WorkflowStarted { input, .. } => {
                assert_eq!(input, json!({"a": 1}));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn a_four_key_object_without_a_kid_is_not_an_envelope() {
        // The pre-#948 strictness against near-envelopes must survive widening
        // the shape check from "exactly 3 keys" to "3 keys, or 4 with a kid".
        let not_an_envelope = json!({
            CODEC_ENVELOPE_KEY: CODEC_ENVELOPE_VERSION_KEYED,
            "codec_id": "xor",
            "data": "AAAA",
            "something_else": true,
        });
        assert!(!is_codec_envelope(&not_an_envelope));

        let numeric_kid = json!({
            CODEC_ENVELOPE_KEY: CODEC_ENVELOPE_VERSION_KEYED,
            "codec_id": "xor",
            "data": "AAAA",
            CODEC_ENVELOPE_KID_KEY: 7,
        });
        assert!(
            !is_codec_envelope(&numeric_kid),
            "a non-string kid is not an envelope"
        );
    }

    #[test]
    fn codec_id_registration_remains_the_kidless_fallback() {
        // Back-compat: a deployment using today's `register()` + `set_default()`
        // API (no key ids at all) keeps decoding its own history verbatim.
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(Arc::new(ReverseCodec));
        let encoded = codecs
            .encode_event(&started(json!({"legacy": true})))
            .expect("encode");

        // Now rotate onto a keyed codec; the old kid-less rows must still decode
        // through the codec_id map.
        codecs
            .register_key("k2", Arc::new(XorCodec(2)))
            .expect("register");
        codecs.set_active_key("k2").expect("activate");
        match codecs.decode_event(encoded).expect("decode") {
            crate::event::WorkflowEvent::WorkflowStarted { input, .. } => {
                assert_eq!(input, json!({"legacy": true}));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn a_keyed_envelope_naming_the_wrong_codec_is_refused() {
        // An earlier fix required the codec_id to match for KID-LESS
        // envelopes. It left the keyed branch short-circuiting on
        // `parts.kid.is_some()`. So an explicit kid that resolved was decoded
        // without ever checking the algorithm the envelope named.
        //
        // That is the hazard `resolve_decoder`'s own doc describes. An
        // unauthenticated codec returns plausible-but-wrong bytes instead of
        // failing. The sweep then re-encrypts that garbage under the active
        // key, which silently and permanently destroys the payload. `XorCodec`
        // is exactly such a codec. It never fails and only returns different
        // bytes, so it can stand in for the real thing here.
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(XorCodec(1)))
            .expect("register k1");
        codecs.set_active_key("k1").expect("activate k1");

        let encoded = codecs
            .encode_event(&started(json!({"secret": "value"})))
            .expect("encode");
        let mut tampered = encoded;
        let field = tampered
            .get_mut("data")
            .and_then(|d| d.get_mut("input"))
            .expect("input envelope");
        // Same registered kid, a codec_id the key is not registered with.
        field["codec_id"] = json!("not-the-registered-codec");

        assert!(
            codecs.decode_event(tampered.clone()).is_err(),
            "a keyed envelope naming a different codec must fail, not decode \
             under the key's own algorithm"
        );

        // And the lossy path degrades to a bounded marker rather than handing
        // workflow code the wrong plaintext.
        let mut lossy = tampered;
        let outcome = codecs.decode_value_lossy(&mut lossy);
        assert_eq!(outcome.failed, 1, "the mismatch is counted as undecodable");
        assert_eq!(outcome.decoded, 0);
    }

    #[test]
    fn retire_key_local_refuses_the_active_key() {
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(XorCodec(1)))
            .expect("register k1");
        codecs
            .register_key("k2", Arc::new(XorCodec(2)))
            .expect("register k2");
        codecs.set_active_key("k2").expect("activate k2");

        assert!(
            codecs.retire_key_local("k2").is_err(),
            "the active key is never retirable"
        );
        codecs
            .retire_key_local("k1")
            .expect("retire the inactive key");
        assert_eq!(codecs.registered_key_ids(), vec!["k2".to_string()]);
        assert!(codecs.codec_for_key("k1").is_none());
    }

    /// Issue #1251: a sweep batch pins the key it is writing onto.
    /// Retirement must refuse that key while the pin holds. That holds even
    /// though a zero census -- no rows committed under it yet -- would
    /// otherwise say it is safe.
    #[test]
    fn retire_key_local_refuses_a_key_pinned_by_a_sweep_batch() {
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(XorCodec(1)))
            .expect("register k1");
        codecs
            .register_key("k2", Arc::new(XorCodec(2)))
            .expect("register k2");
        codecs.set_active_key("k2").expect("activate k2");

        let pin = codecs.pin_key_for_sweep("k1");
        assert!(codecs.is_pinned_by_sweep("k1"));

        let err = codecs
            .retire_key_local("k1")
            .expect_err("a pinned key must not be retirable");
        assert!(matches!(err, HarvestError::Config(_)), "{err:?}");
        assert_eq!(
            codecs.registered_key_ids(),
            vec!["k1".to_string(), "k2".to_string()],
            "the refused retirement must not have removed the key"
        );

        drop(pin);
        assert!(!codecs.is_pinned_by_sweep("k1"));
        codecs
            .retire_key_local("k1")
            .expect("retirable once the pin is released");
    }

    /// Several batches -- one per shard -- can pin the same key id at once.
    /// The key must stay protected until every pin on it releases, not just
    /// the first.
    #[test]
    fn a_key_pinned_by_two_batches_stays_protected_until_both_release() {
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(XorCodec(1)))
            .expect("register k1");
        codecs
            .register_key("k2", Arc::new(XorCodec(2)))
            .expect("register k2");
        codecs.set_active_key("k2").expect("activate k2");

        let pin_a = codecs.pin_key_for_sweep("k1");
        let pin_b = codecs.pin_key_for_sweep("k1");

        drop(pin_a);
        assert!(
            codecs.is_pinned_by_sweep("k1"),
            "one release must not clear a second, still-live pin"
        );
        assert!(codecs.retire_key_local("k1").is_err());

        drop(pin_b);
        assert!(!codecs.is_pinned_by_sweep("k1"));
        codecs
            .retire_key_local("k1")
            .expect("retirable once both pins are released");
    }

    /// Issue #1815: `key_ids` returns the key set and the active key together.
    #[test]
    fn key_ids_returns_the_registered_and_active_keys() {
        let codecs = PayloadCodecs::default();
        assert_eq!(
            codecs.key_ids(),
            (Vec::new(), CODEC_LEGACY_KEY_ID.to_owned())
        );
        for key in ["k2", "k1"] {
            codecs
                .register_key(key, Arc::new(IdentityCodec))
                .expect("register a key");
        }
        codecs.set_active_key("k2").expect("activate k2");
        assert_eq!(
            codecs.key_ids(),
            (vec!["k1".to_owned(), "k2".to_owned()], "k2".to_owned())
        );
    }

    /// Issue #1815: every key change moves the epoch when it happens, so a
    /// worker can tell when the policy behind its cohort changed. Activating
    /// the key that is already active changes nothing. Retiring a key that is
    /// not registered changes nothing either.
    #[test]
    fn a_key_change_moves_the_key_epoch() {
        let codecs = PayloadCodecs::default();
        let start = codecs.key_state().epoch;
        assert_eq!((start.generation, start.changed_at), (0, None));
        let before = std::time::Instant::now();
        codecs
            .register_key("k1", Arc::new(IdentityCodec))
            .expect("register k1");
        let registered = codecs.key_state().epoch;
        assert_eq!(registered.generation, 1);
        assert!(registered.changed_at.is_some_and(|at| at >= before));
        codecs
            .register_key("k2", Arc::new(IdentityCodec))
            .expect("register k2");
        codecs.set_active_key("k2").expect("activate k2");
        assert_eq!(codecs.key_state().epoch.generation, 3);
        codecs.set_active_key("k2").expect("activate k2 again");
        assert_eq!(codecs.key_state().epoch.generation, 3, "no change, no move");
        codecs.retire_key_local("k1").expect("retire k1");
        let state = codecs.key_state();
        assert_eq!(state.epoch.generation, 4);
        codecs.retire_key_local("k1").expect("retire k1 again");
        codecs
            .retire_key_local("absent")
            .expect("retire an unknown key");
        let state = codecs.key_state();
        assert_eq!(state.epoch.generation, 4, "no removal, no move");
        assert_eq!(
            (state.registered, state.active),
            (vec!["k2".to_owned()], "k2".to_owned())
        );
    }

    /// The `any_keys` mirror must be published **under** the map lock.
    ///
    /// It is a lock-free fast path for `has_keyed_codecs`. A stale `false`
    /// makes `resolve_decoder` skip the keyed lookup entirely, and encoding
    /// falls back to the default codec. A non-empty keyed registry then
    /// behaves as if it were empty. Storing it after `drop(guard)` leaves the
    /// store unordered with respect to the map mutation, so two writers can
    /// interleave. A retirement removes the last key and computes `false`. A
    /// registration then inserts and stores `true`. The retirement's delayed
    /// store then overwrites it with `false`.
    ///
    /// Source-level because the hazard is *statement order* across two
    /// functions. No single-threaded assertion can observe it. The race
    /// window is a few instructions wide, so a timing test would be flaky in
    /// both directions.
    #[test]
    fn the_key_presence_mirror_is_published_under_the_lock() {
        let src = include_str!("payload_codec.rs");
        for func in ["pub fn register_key(", "pub fn retire_key_local("] {
            let start = src
                .find(func)
                .expect("both key-mutating functions must exist");
            let body = &src[start..];
            let end = body[1..].find("\n    /// ").map_or(body.len(), |o| o + 1);
            let body = &body[..end];

            // Match the STATEMENTS, not the prose. The comments below each of
            // these lines discuss `drop(guard)` by name. A bare substring
            // search finds the explanation before the code it explains.
            let store = body
                .find("self.any_keys.store(")
                .expect("each key-mutating function must publish the presence mirror");
            let unlock = body
                .find("drop(guard);")
                .expect("each key-mutating function must release the write guard");
            assert!(
                store < unlock,
                "{func}: the any_keys store must happen BEFORE drop(guard), or it is \
                 unordered against the map mutation and a concurrent register/retire \
                 pair can leave the mirror disagreeing with a non-empty map"
            );
        }
    }

    // ── codec failure classification (issue #2065) ───────────────────────

    /// A codec whose `encode` always fails, as a remote key service can.
    #[derive(Debug)]
    struct BrokenEncode;

    impl PayloadCodec for BrokenEncode {
        fn codec_id(&self) -> &'static str {
            "broken"
        }
        fn encode(&self, _raw: &[u8]) -> Result<Vec<u8>, CodecError> {
            Err(CodecError("key service down".to_string()))
        }
        fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(encoded.to_vec())
        }
    }

    fn broken_codecs() -> PayloadCodecs {
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(Arc::new(BrokenEncode));
        codecs.set_column_encoding(true);
        codecs
    }

    #[test]
    fn an_encode_failure_is_a_codec_failure() {
        let err = broken_codecs()
            .encode_column(&json!({"k": "v"}))
            .expect_err("the codec fails");
        assert!(matches!(err, HarvestError::Codec(_)), "{err:?}");
        assert!(err.is_codec_failure());
    }

    #[test]
    fn a_decode_failure_is_a_codec_failure() {
        let codecs = PayloadCodecs::default();
        let envelope = json!({
            CODEC_ENVELOPE_KEY: 1,
            "codec_id": "identity",
            "data": "not base64 !!",
        });
        let err = codecs.decode_column(&envelope).expect_err("bad base64");
        assert!(matches!(err, HarvestError::Codec(_)), "{err:?}");
        assert!(err.is_codec_failure());
    }

    #[test]
    fn unknown_codec_errors_are_codec_failures() {
        assert!(
            HarvestError::UnknownCodecKey {
                key_id: "k".into(),
                codec_id: "c".into(),
            }
            .is_codec_failure()
        );
        assert!(HarvestError::UnknownPayloadCodec { id: "c".into() }.is_codec_failure());
    }

    #[test]
    fn other_errors_are_not_codec_failures() {
        assert!(!HarvestError::Config("terminal target".into()).is_codec_failure());
        assert!(!HarvestError::NotFound("x".into()).is_codec_failure());
    }

    // ── recode for a row copy (issue #2065) ──────────────────────────────

    #[cfg(feature = "db")]
    fn keyed_codecs(columns: bool) -> PayloadCodecs {
        let codecs = PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(XorCodec(1)))
            .expect("register k1");
        codecs.set_active_key("k1").expect("activate k1");
        codecs.set_column_encoding(columns);
        codecs
    }

    #[cfg(feature = "db")]
    #[test]
    fn recode_encodes_a_legacy_plaintext_value() {
        let codecs = keyed_codecs(true);
        let plain = json!({"ssn": "123-45-6789"});
        let copied = codecs.recode_column_for_copy(&plain).expect("recode");
        assert!(is_codec_envelope(&copied), "{copied}");
        assert_eq!(codecs.decode_column(&copied).expect("decode"), plain);
    }

    #[cfg(feature = "db")]
    #[test]
    fn recode_rewraps_ciphertext_once() {
        let codecs = keyed_codecs(true);
        let plain = json!({"ssn": "123-45-6789"});
        let stored = codecs.encode_column(&plain).expect("encode");
        let copied = codecs.recode_column_for_copy(&stored).expect("recode");
        assert!(is_codec_envelope(&copied));
        assert_eq!(
            codecs.decode_column(&copied).expect("decode"),
            plain,
            "one decode must give the plaintext, not another envelope"
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn recode_leaves_plaintext_in_clear_while_column_encoding_is_off() {
        let codecs = keyed_codecs(false);
        let plain = json!({"a": 1});
        assert_eq!(
            codecs.recode_column_for_copy(&plain).expect("recode"),
            plain
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn recode_keeps_ciphertext_while_column_encoding_is_off() {
        let on = keyed_codecs(true);
        let stored = on.encode_column(&json!({"a": 1})).expect("encode");
        let off = keyed_codecs(false);
        assert_eq!(
            off.recode_column_for_copy(&stored).expect("recode"),
            stored,
            "a copy must not turn ciphertext into clear"
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn recode_keeps_the_stored_bytes_when_the_key_is_missing() {
        let writer = keyed_codecs(true);
        let stored = writer.encode_column(&json!({"a": 1})).expect("encode");
        let reader = PayloadCodecs::default();
        reader.set_column_encoding(true);
        assert_eq!(
            reader.recode_column_for_copy(&stored).expect("recode"),
            stored,
            "an unreadable value is copied as stored, never dropped or guessed"
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn recode_keeps_a_corrupt_envelope_as_stored() {
        let codecs = keyed_codecs(true);
        let corrupt = json!({
            CODEC_ENVELOPE_KEY: CODEC_ENVELOPE_VERSION_KEYED,
            "codec_id": "xor",
            "kid": "k1",
            "data": "not base64 !!",
        });
        assert_eq!(
            codecs.recode_column_for_copy(&corrupt).expect("recode"),
            corrupt,
            "an unreadable value is copied as stored"
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn recode_keeps_the_stored_bytes_when_the_decoded_bytes_are_not_json() {
        let codecs = keyed_codecs(true);
        let bytes = XorCodec(1).encode(b"not json").expect("encode");
        let stored = PayloadCodecs::envelope("xor", "k1", &bytes, false);
        assert_eq!(
            codecs.recode_column_for_copy(&stored).expect("recode"),
            stored
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn recode_reports_an_encode_failure() {
        let err = broken_codecs()
            .recode_column_for_copy(&json!({"a": 1}))
            .expect_err("the codec fails");
        assert!(err.is_codec_failure(), "{err:?}");
    }

    /// The decode that issue #2136 replaced: decode each payload in place,
    /// then let serde rebuild the whole tree.
    fn rebuilding_decode(codecs: &PayloadCodecs, mut wire: Value) -> HarvestResult<Value> {
        if let Some(data) = wire.get_mut("data") {
            for key in crate::payload_store::PAYLOAD_FIELD_KEYS {
                if let Some(payload) = data.get_mut(key) {
                    *payload = codecs.decode_payload_owned(std::mem::take(payload))?;
                }
            }
        }
        let event: crate::event::WorkflowEvent = serde_json::from_value(wire)?;
        Ok(serde_json::to_value(event)?)
    }

    /// Decode `wire` both ways and return whether the slow path ran.
    fn assert_decodes_like_a_rebuild(codecs: &PayloadCodecs, wire: &Value) -> bool {
        let expected = rebuilding_decode(codecs, wire.clone()).expect("rebuilding decode");
        let (event, slow) = codecs
            .decode_event_moving_payloads(wire.clone())
            .expect("moving decode");
        assert_eq!(
            serde_json::to_value(event).unwrap(),
            expected,
            "wire: {wire}"
        );
        slow
    }

    #[test]
    fn decode_moves_every_payload_kind_into_its_field() {
        let id = crate::types::ActivityExecId::new().to_string();
        let doc = json!({"a": [1, {"b": "c"}], "d": null});
        let wires = [
            json!({"type": "ActivityScheduled", "data": {
                "activity_id": id, "name": "n", "input": doc, "queue": "q"}}),
            json!({"type": "ActivityCompleted", "data": {"activity_id": id, "output": doc}}),
            json!({"type": "WorkflowStarted", "data": {"input": doc,
                "timestamp": "2026-01-01T00:00:00Z", "last_completion_result": doc}}),
            json!({"type": "WorkflowFailed", "data": {"error": "e", "details": doc}}),
            json!({"type": "WorkflowFailed", "data": {"error": "e", "details": null}}),
            json!({"type": "WorkflowFailed", "data": {"error": "e"}}),
            json!({"type": "SignalReceived", "data": {"signal_name": "s", "payload": doc}}),
            json!({"type": "WorkflowCompleted", "data": {"output": null}}),
        ];
        let mut codecs = PayloadCodecs::default();
        for wire in &wires {
            assert!(!assert_decodes_like_a_rebuild(&codecs, wire));
        }
        codecs.set_default(Arc::new(XorCodec(0x5a)));
        for wire in &wires {
            let event: crate::event::WorkflowEvent =
                serde_json::from_value(wire.clone()).expect("fixture");
            let stored = codecs.encode_event(&event).expect("encode");
            assert!(!assert_decodes_like_a_rebuild(&codecs, &stored));
        }
    }

    #[test]
    fn decode_keeps_ignoring_a_payload_key_the_variant_lacks() {
        let wire = json!({"type": "WorkflowCancelled",
            "data": {"reason": "r", "input": {"a": 1}}});
        assert!(assert_decodes_like_a_rebuild(
            &PayloadCodecs::default(),
            &wire
        ));
    }

    #[test]
    fn decode_errors_still_name_the_bad_field() {
        let wire = json!({"type": "ActivityCompleted",
            "data": {"activity_id": 5, "output": {"a": 1}}});
        let codecs = PayloadCodecs::default();
        let moved = codecs.decode_event(wire.clone()).unwrap_err().to_string();
        let rebuilt = rebuilding_decode(&codecs, wire).unwrap_err().to_string();
        assert_eq!(moved, rebuilt);
    }

    /// Every variant takes the fast path, so `payload_slot` names every
    /// payload field (issue #2136).
    ///
    /// The derived `Arbitrary` picks the variant from the first four bytes
    /// as a `u32`. Four equal bytes `b` select variant `b * count / 255`, so
    /// the sweep over `b` reaches every variant.
    #[cfg(feature = "fuzzing")]
    #[test]
    fn every_arbitrary_event_decodes_on_the_fast_path() {
        use arbitrary::{Arbitrary, Unstructured};
        let codecs = PayloadCodecs::default();
        let mut state: u64 = 0x2136;
        let mut types = std::collections::BTreeSet::new();
        for b in 0..=u8::MAX {
            for _ in 0..16 {
                let mut bytes = vec![b; 4];
                bytes.extend((0..1024).map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_le_bytes()[0]
                }));
                let event = crate::event::WorkflowEvent::arbitrary(&mut Unstructured::new(&bytes))
                    .expect("1028 bytes build an event");
                types.insert(event.type_name());
                let stored = codecs.encode_event(&event).expect("encode");
                assert!(
                    !assert_decodes_like_a_rebuild(&codecs, &stored),
                    "{} took the slow path",
                    event.type_name()
                );
            }
        }
        // History is append-only, so no variant is ever removed. The count
        // only grows, and this bound never needs an edit.
        assert!(types.len() >= 53, "the sweep reached {types:?}");
    }

    // ── encode moves payload trees (issue #2499) ─────────────────────────

    /// The encode that issue #2499 replaced: serialize the whole event, then
    /// encode each payload in place.
    fn rebuilding_encode(
        codecs: &PayloadCodecs,
        event: &crate::event::WorkflowEvent,
    ) -> HarvestResult<Value> {
        let mut value = serde_json::to_value(event)?;
        codecs.transform_event_data(&mut value)?;
        Ok(value)
    }

    /// Each payload-bearing event, with a nested tree in each payload field.
    fn every_payload_bearing_event_with_trees() -> Vec<crate::event::WorkflowEvent> {
        let mut events = every_payload_bearing_event();
        for event in &mut events {
            for key in crate::payload_store::PAYLOAD_FIELD_KEYS {
                if let Some(slot) = event.payload_slot(key) {
                    slot.fill(json!({"key": key, "tree": [1, {"x": "y"}, null]}));
                }
            }
        }
        events
    }

    /// Payload values that the encode must store exactly as before.
    fn edge_case_events() -> Vec<crate::event::WorkflowEvent> {
        use crate::event::WorkflowEvent;
        let failed = |details| WorkflowEvent::WorkflowFailed {
            error: "e".into(),
            error_type: None,
            details,
            non_retryable: None,
        };
        let envelope = json!({
            CODEC_ENVELOPE_KEY: 1, "codec_id": "identity", "data": "e30="
        });
        vec![
            failed(None),
            failed(Some(Value::Null)),
            WorkflowEvent::WorkflowCompleted {
                output: Value::Null,
            },
            started(json!({"nested": envelope})),
            WorkflowEvent::WorkflowCompleted { output: envelope },
            WorkflowEvent::WorkflowCancelled { reason: "r".into() },
        ]
    }

    /// The lift takes each non-null payload that serde writes, and only
    /// those, each from the field that serde writes under its key.
    ///
    /// The encode fast path copies a payload that has no slot. So only this
    /// check finds a missed or a wrong slot.
    fn assert_lifts_each_wire_payload(event: &crate::event::WorkflowEvent) {
        let wire = serde_json::to_value(event).expect("serialize");
        let mut moved = event.clone();
        let lifted = lift_payloads(&mut moved);
        for (payload, key) in lifted.iter().zip(crate::payload_store::PAYLOAD_FIELD_KEYS) {
            let expected = wire
                .get("data")
                .and_then(|data| data.get(key))
                .filter(|field| !field.is_null());
            assert_eq!(
                payload.as_ref(),
                expected,
                "{} lifts the wrong payload for `{key}`",
                event.type_name()
            );
        }
    }

    fn assert_encodes_like_a_rebuild(codecs: &PayloadCodecs, event: &crate::event::WorkflowEvent) {
        assert_lifts_each_wire_payload(event);
        let expected = rebuilding_encode(codecs, event).expect("rebuilding encode");
        let (owned, slow) = codecs
            .encode_event_moving_payloads(event.clone())
            .expect("moving encode");
        assert!(!slow, "{} took the slow path", event.type_name());
        assert_eq!(owned, expected, "{}", event.type_name());
        let borrowed = codecs.encode_event(event).expect("borrowed encode");
        assert_eq!(borrowed, expected, "{}", event.type_name());
        let moved = codecs
            .encode_event_owned(event.clone())
            .expect("owned encode");
        assert_eq!(moved, expected, "{}", event.type_name());
        assert_eq!(
            json_encode(codecs, event),
            reparsed(&expected),
            "{}",
            event.type_name()
        );
    }

    /// The value of the text that [`PayloadCodecs::encode_event_json`] writes.
    fn json_encode(codecs: &PayloadCodecs, event: &crate::event::WorkflowEvent) -> Value {
        let text = codecs.encode_event_json(event).expect("text encode");
        serde_json::from_slice(&text).expect("the text is JSON")
    }

    /// `value` written as text and parsed again, as the `jsonb` bind does.
    ///
    /// The parser of `serde_json` can round the last bit of a float. So a
    /// test compares two parsed texts, never a parsed text with a `Value`.
    /// Both texts write each float with the same shortest digits.
    fn reparsed(value: &Value) -> Value {
        serde_json::from_slice(&serde_json::to_vec(value).expect("write")).expect("parse")
    }

    /// The text encode writes a float with the digits of the `Value` encode.
    #[test]
    fn the_text_encode_writes_each_float_like_the_value_encode() {
        let codecs = PayloadCodecs::default();
        let event = started(json!({"f": 8.751_974_992_468_053e38, "g": 0.1}));
        let text = codecs.encode_event_json(&event).expect("text encode");
        let value =
            serde_json::to_vec(&codecs.encode_event(&event).expect("encode")).expect("write");
        let text = String::from_utf8(text).expect("UTF-8");
        let value = String::from_utf8(value).expect("UTF-8");
        assert!(text.contains("8.751974992468053e+38"), "{text}");
        assert!(value.contains("8.751974992468053e+38"), "{value}");
        assert!(text.contains("0.1"), "{text}");
    }

    // ── encode to text without a copy (issue #2804) ──────────────────────

    /// The serializer writes the envelope key without an escape. The text
    /// check in `text_names_the_envelope_key` depends on this.
    #[test]
    fn the_envelope_key_serializes_verbatim() {
        let quoted = serde_json::to_string(CODEC_ENVELOPE_KEY).expect("serialize");
        assert_eq!(quoted, format!("\"{CODEC_ENVELOPE_KEY}\""));
    }

    /// The identity codec writes plain events on the fast path, and the text
    /// holds the same value as the `Value` encode.
    #[test]
    fn identity_text_encode_takes_the_fast_path() {
        let codecs = PayloadCodecs::default();
        let mut events = every_payload_bearing_event_with_trees();
        events.push(crate::event::WorkflowEvent::WorkflowCancelled { reason: "r".into() });
        for event in &events {
            let (text, slow) = codecs.encode_event_json_tracked(event).expect("encode");
            assert!(!slow, "{} took the slow path", event.type_name());
            let value: Value = serde_json::from_slice(&text).expect("JSON");
            assert_eq!(
                value,
                codecs.encode_event(event).unwrap(),
                "{}",
                event.type_name()
            );
        }
    }

    /// An envelope shape at any depth sends the text encode to the slow path,
    /// which escapes it as the `Value` encode does.
    #[test]
    fn an_envelope_shape_sends_the_text_encode_to_the_slow_path() {
        let codecs = PayloadCodecs::default();
        for event in &edge_case_events()[3..5] {
            let (text, slow) = codecs.encode_event_json_tracked(event).expect("encode");
            assert!(slow, "{} took the fast path", event.type_name());
            let value: Value = serde_json::from_slice(&text).expect("JSON");
            assert_eq!(value, codecs.encode_event(event).unwrap());
            assert!(
                value.to_string().contains("\"codec_id\":\"identity\""),
                "the shape is escaped: {value}"
            );
        }
    }

    /// The key inside a string is a false alarm. It costs the slow path, and
    /// the stored value does not change.
    #[test]
    fn the_envelope_key_in_a_string_is_stored_unchanged() {
        let codecs = PayloadCodecs::default();
        let event = started(json!({"note": CODEC_ENVELOPE_KEY}));
        let (text, slow) = codecs.encode_event_json_tracked(&event).expect("encode");
        assert!(slow, "the scan sees the key");
        let value: Value = serde_json::from_slice(&text).expect("JSON");
        assert_eq!(value, serde_json::to_value(&event).unwrap());
    }

    /// A codec that is not the identity codec always takes the slow path.
    #[test]
    fn a_real_codec_sends_the_text_encode_to_the_slow_path() {
        for codecs in identity_xor_and_keyed_codecs().into_iter().skip(1) {
            let event = started(json!({"secret": "value"}));
            let (text, slow) = codecs.encode_event_json_tracked(&event).expect("encode");
            assert!(slow);
            let value: Value = serde_json::from_slice(&text).expect("JSON");
            assert!(is_codec_envelope(&value["data"]["input"]), "{value}");
            assert_eq!(value, codecs.encode_event(&event).unwrap());
        }
    }

    /// A codec failure fails the text encode, as it fails the `Value` encode.
    #[test]
    fn the_text_encode_reports_a_codec_failure() {
        let err = broken_codecs()
            .encode_event_json(&started(json!({"secret": 1})))
            .expect_err("the codec fails");
        assert!(err.is_codec_failure(), "{err:?}");
    }

    fn identity_xor_and_keyed_codecs() -> Vec<PayloadCodecs> {
        let mut xor = PayloadCodecs::default();
        xor.set_default(Arc::new(XorCodec(0x5a)));
        let keyed = PayloadCodecs::default();
        keyed
            .register_key("k-2499", Arc::new(XorCodec(0x33)))
            .expect("register key");
        keyed.set_active_key("k-2499").expect("activate key");
        vec![PayloadCodecs::default(), xor, keyed]
    }

    /// The moving encode stores every payload field as the rebuild does.
    #[test]
    fn encode_moves_every_payload_kind_like_a_rebuild() {
        for codecs in identity_xor_and_keyed_codecs() {
            for event in every_payload_bearing_event_with_trees() {
                assert_encodes_like_a_rebuild(&codecs, &event);
            }
        }
    }

    /// A null payload, an absent `Option` payload, an envelope-shaped
    /// payload and an event with no payload all encode as before.
    #[test]
    fn encode_keeps_null_absent_and_escaped_payloads() {
        for codecs in identity_xor_and_keyed_codecs() {
            for event in edge_case_events() {
                assert_encodes_like_a_rebuild(&codecs, &event);
            }
        }
        let codecs = PayloadCodecs::default();
        let absent = codecs.encode_event(&edge_case_events()[0]).expect("encode");
        assert!(absent["data"].get("details").is_none(), "{absent}");
        let escaped = codecs.encode_event(&edge_case_events()[4]).expect("encode");
        assert_eq!(
            escaped["data"]["output"][CODEC_ENVELOPE_KEY]["codec_id"], "identity",
            "an envelope-shaped payload is escaped: {escaped}"
        );
    }

    /// A lifted payload goes back to its field unchanged.
    #[test]
    fn restore_returns_each_lifted_payload_to_its_field() {
        for original in every_payload_bearing_event_with_trees() {
            let mut event = original.clone();
            let lifted = lift_payloads(&mut event);
            assert!(
                lifted.iter().any(Option::is_some),
                "{}",
                original.type_name()
            );
            restore_payloads(&mut event, lifted);
            assert_eq!(
                serde_json::to_value(&event).unwrap(),
                serde_json::to_value(&original).unwrap(),
                "{}",
                original.type_name()
            );
        }
    }

    /// A lifted payload with no `data` key sends the encode to the slow path.
    #[test]
    fn a_lifted_payload_with_no_data_key_is_unplaced() {
        let mut lifted = LiftedPayloads::default();
        let mut field = json!(null);
        let mut fields: [Option<&mut Value>; 6] = Default::default();
        assert!(!has_unplaced_payload(&lifted, &fields), "nothing lifted");
        fields[0] = Some(&mut field);
        assert!(!has_unplaced_payload(&lifted, &fields), "a key, no payload");
        lifted[0] = Some(json!({"a": 1}));
        assert!(
            !has_unplaced_payload(&lifted, &fields),
            "a payload, its key"
        );
        lifted[1] = Some(json!({"b": 2}));
        assert!(has_unplaced_payload(&lifted, &fields), "a payload, no key");
    }

    /// The slow path encodes as the rebuild does.
    #[test]
    fn the_slow_encode_path_matches_a_rebuild() {
        for codecs in identity_xor_and_keyed_codecs() {
            for event in every_payload_bearing_event_with_trees() {
                let mut moved = event.clone();
                let lifted = lift_payloads(&mut moved);
                let slow = codecs
                    .encode_lifted_slowly(moved, lifted)
                    .expect("slow encode");
                assert_eq!(slow, rebuilding_encode(&codecs, &event).unwrap());
            }
        }
    }

    /// A codec failure fails the moving encode, as it failed the rebuild.
    #[test]
    fn the_moving_encode_reports_a_codec_failure() {
        let event = started(json!({"secret": 1}));
        let err = broken_codecs()
            .encode_event_owned(event.clone())
            .expect_err("the codec fails");
        assert!(err.is_codec_failure(), "{err:?}");
        let err = broken_codecs()
            .encode_event(&event)
            .expect_err("the codec fails");
        assert!(err.is_codec_failure(), "{err:?}");
    }

    /// A codec that fails with the plaintext as its message.
    #[derive(Debug)]
    struct NamesItsInput;

    impl PayloadCodec for NamesItsInput {
        fn codec_id(&self) -> &'static str {
            "names-its-input"
        }
        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
            Err(CodecError(String::from_utf8_lossy(raw).into_owned()))
        }
        fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(encoded.to_vec())
        }
    }

    /// With two failing payloads, the same payload fails first as in the
    /// rebuild. The loop encodes in `PAYLOAD_FIELD_KEYS` order.
    ///
    /// `WorkflowStarted` is the only variant with two payloads. Its two keys
    /// sort in the same order, so this pins the order for each variant today.
    #[test]
    fn the_first_codec_error_names_the_same_field_as_the_rebuild() {
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(Arc::new(NamesItsInput));
        let event = crate::event::WorkflowEvent::WorkflowStarted {
            input: json!("from-input"),
            timestamp: jiff::Timestamp::now(),
            last_completion_result: Some(json!("from-carryover")),
            last_error: None,
            scheduled_time: None,
        };
        let expected = rebuilding_encode(&codecs, &event)
            .expect_err("the codec fails")
            .to_string();
        assert!(expected.contains("from-input"), "{expected}");
        let owned = codecs
            .encode_event_owned(event.clone())
            .expect_err("the codec fails");
        assert_eq!(owned.to_string(), expected);
        let borrowed = codecs.encode_event(&event).expect_err("the codec fails");
        assert_eq!(borrowed.to_string(), expected);
    }

    /// Every variant encodes on the fast path, and stores what the rebuild
    /// stores.
    ///
    /// The sweep selects variants as in
    /// `every_arbitrary_event_decodes_on_the_fast_path`.
    #[cfg(feature = "fuzzing")]
    #[test]
    fn every_arbitrary_event_encodes_like_a_rebuild() {
        use arbitrary::{Arbitrary, Unstructured};
        let all = identity_xor_and_keyed_codecs();
        let mut state: u64 = 0x2499;
        let mut types = std::collections::BTreeSet::new();
        for b in 0..=u8::MAX {
            for _ in 0..16 {
                let mut bytes = vec![b; 4];
                bytes.extend((0..1024).map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_le_bytes()[0]
                }));
                let event = crate::event::WorkflowEvent::arbitrary(&mut Unstructured::new(&bytes))
                    .expect("1028 bytes build an event");
                types.insert(event.type_name());
                for codecs in &all {
                    assert_encodes_like_a_rebuild(codecs, &event);
                }
            }
        }
        assert!(types.len() >= 53, "the sweep reached {types:?}");
    }
}
