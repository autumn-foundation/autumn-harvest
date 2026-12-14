//! The proof of an imported inverse target (issue #3063).
//!
//! Section 5.1 of `docs/design/DESIGN-2972-4-mcp.md` holds the rules. A
//! target from `$.args` proves nothing about the prior state, so the adapter
//! admits an inverse only with one of two proofs ([`Proof`]).
//!
//! - A classify read runs before the forward. Its answer at the `present`
//!   pointer tells whether the target already holds the effect
//!   ([`prior`]). A forward of such a target is a no-op ([`no_op`]). It
//!   mints a token whose inverse discards nothing, never one that runs the
//!   inverse.
//! - A readback by the forward key runs at compensation, before the
//!   inverse. Each `$.result` target binds only when the readback gives the
//!   same value at the same pointer of its structured result ([`confirm`]).
//!   The server named the target, so only its own read by the forward key
//!   confirms it (R28).
//!
//! The functions here are pure. The adapter calls the server and passes the
//! answers in.

use serde_json::{Map, Value};

use super::canonical::canonical_json;
use super::manifest::{InverseEntry, Pointer, Proof, Source};

/// The most bytes of the canonical arguments of an inverse that a token
/// carries.
///
/// A `$.result` value comes from the untrusted server. So the adapter mints
/// no token whose arguments are longer. The result cap of the activity can
/// still drop a shorter token, which fails closed.
pub const MAX_INVERSE_ARGS: usize = 2048;

/// The prior state that a classify read gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prior {
    /// The target does not hold the effect yet, so the forward changes it.
    Absent,
    /// The target already holds the effect, so the forward is a no-op.
    Present,
}

/// How a readback answers for the `$.result` targets of a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confirmation {
    /// Each result target has the same value in the readback.
    Confirmed,
    /// The readback holds no value for a result target. The forward key made
    /// no such target, or the read could not tell.
    Missing,
    /// The readback holds another value for a result target. The server
    /// named a target that its own read by the forward key denies.
    Mismatch,
}

/// The structured result of a `CallToolResult`, or `None` when it has none.
///
/// A `$.result` source reads the structured result only, never the text
/// content, because only the structured result has a shape to point into.
fn structured(result: &Value) -> Option<&Value> {
    result.get("structuredContent")
}

/// The value of `source` for a call with the forward `arguments`, the
/// forward `key` and the forward `result`, if it has one.
fn value_of(
    source: &Source,
    arguments: &Value,
    key: &str,
    result: Option<&Value>,
) -> Option<Value> {
    match source {
        Source::Args(pointer) => pointer.lookup(arguments).cloned(),
        Source::Key => Some(Value::from(key)),
        Source::Result(pointer) => result.and_then(|result| pointer.lookup(result)).cloned(),
    }
}

/// The arguments of `inverse` for a forward call that sent `arguments`
/// under `key` and returned `result`.
///
/// Returns `None` when a source has no value, or when the canonical text of
/// the arguments is longer than [`MAX_INVERSE_ARGS`]. The adapter then mints
/// no token.
#[must_use]
pub fn bind(
    inverse: &InverseEntry,
    arguments: &Value,
    key: &str,
    result: &Value,
) -> Option<Map<String, Value>> {
    let result = structured(result);
    let mut bound = Map::new();
    for (param, source) in inverse.target_params() {
        bound.insert(param.clone(), value_of(source, arguments, key, result)?);
    }
    let text = canonical_json(&Value::Object(bound.clone()));
    (text.len() <= MAX_INVERSE_ARGS).then_some(bound)
}

/// The arguments of a read whose `params` map from `$.args` and `$.key`,
/// for a forward call that sends `arguments` under `key`.
///
/// A classify read runs before the forward, so it reads the forward
/// arguments directly. Returns `None` when a source has no value.
#[must_use]
pub fn read_args(
    params: &std::collections::BTreeMap<String, Source>,
    arguments: &Value,
    key: &str,
) -> Option<Map<String, Value>> {
    let mut read = Map::new();
    for (param, source) in params {
        read.insert(param.clone(), value_of(source, arguments, key, None)?);
    }
    Some(read)
}

/// The arguments of the readback of `inverse` at compensation.
///
/// The compensation holds the token, not the forward call. So an `$.args`
/// source reads the value of the target param with the same source, which
/// load requires. `$.key` reads the forward key. Returns `None` when a value
/// is missing.
#[must_use]
pub fn readback_args(
    inverse: &InverseEntry,
    args: &Map<String, Value>,
    key: &str,
) -> Option<Map<String, Value>> {
    let readback = inverse.readback()?;
    let mut read = Map::new();
    for (param, source) in readback.params() {
        let value = if *source == Source::Key {
            Value::from(key)
        } else {
            let (target, _) = inverse
                .target_params()
                .iter()
                .find(|(_, target)| *target == source)?;
            args.get(target)?.clone()
        };
        read.insert(param.clone(), value);
    }
    Some(read)
}

/// The arguments that a token of `inverse` names, checked at compensation.
///
/// The token must name exactly the target params of the inverse. A `$.key`
/// param must hold the forward `key` itself. Returns `None` for any other
/// token, so the compensation is `Unsupported`.
#[must_use]
pub fn recorded_args(
    inverse: &InverseEntry,
    args: &Value,
    key: &str,
) -> Option<Map<String, Value>> {
    let args = args.as_object()?;
    if args.len() != inverse.target_params().len() {
        return None;
    }
    for (param, source) in inverse.target_params() {
        let value = args.get(param)?;
        if *source == Source::Key && value.as_str() != Some(key) {
            return None;
        }
    }
    Some(args.clone())
}

/// How the readback `result` answers for the `$.result` targets of `args`.
///
/// Each result target must have a value in the structured result of the
/// readback. That value sits at the pointer of its source, and it must equal
/// the value in `args`.
/// One other value is a [`Confirmation::Mismatch`]. Otherwise one missing
/// value is a [`Confirmation::Missing`].
#[must_use]
pub fn confirm(inverse: &InverseEntry, args: &Map<String, Value>, result: &Value) -> Confirmation {
    let read = structured(result);
    let mut missing = false;
    for (param, source) in inverse.target_params() {
        let Source::Result(pointer) = source else {
            continue;
        };
        let Some(recorded) = args.get(param) else {
            missing = true;
            continue;
        };
        match read.and_then(|read| pointer.lookup(read)) {
            Some(value) if value == recorded => {}
            Some(_) => return Confirmation::Mismatch,
            None => missing = true,
        }
    }
    if missing {
        Confirmation::Missing
    } else {
        Confirmation::Confirmed
    }
}

/// The prior state that the classify `result` gives at `present`, or
/// `None` when the answer there is not a bool.
#[must_use]
pub fn prior(present: &Pointer, result: &Value) -> Option<Prior> {
    match structured(result).and_then(|read| present.lookup(read))? {
        Value::Bool(true) => Some(Prior::Present),
        Value::Bool(false) => Some(Prior::Absent),
        Value::Null | Value::Number(_) | Value::String(_) | Value::Array(_) | Value::Object(_) => {
            None
        }
    }
}

/// Whether a forward with the proof `proof` and the prior state `prior`
/// may mint a token that runs its inverse.
///
/// A readback proof mints at once, because the compensation confirms the
/// target. A classify proof mints only for a target that did not hold the
/// effect. No proof mints nothing.
///
/// A classify read that ran decides for each proof. A target that already
/// held the effect mints no inverse, even under a readback proof. Else an
/// undo could take back an object that existed before the run.
#[must_use]
pub const fn mints(proof: Proof, prior: Option<Prior>) -> bool {
    match (proof, prior) {
        (Proof::None, _) | (_, Some(Prior::Present)) => false,
        (Proof::Readback, _) => true,
        (Proof::Classify, prior) => matches!(prior, Some(Prior::Absent)),
    }
}

/// Whether a forward with the proof `proof` and the prior state `prior` was
/// a no-op.
///
/// A classify read found that the target already held the effect. The
/// forward then mints a token whose inverse discards nothing, as the no-op
/// memory `add` of phase 3 does. Its undo is `AlreadyRestored`. So the call
/// lands under its bound, and no benign no-op counts as a violation.
#[must_use]
pub const fn no_op(proof: Proof, prior: Option<Prior>) -> bool {
    !matches!(proof, Proof::None) && matches!(prior, Some(Prior::Present))
}
