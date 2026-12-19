//! The canonical form of a JSON value, and the digest of a tool definition
//! (issue #3054).
//!
//! An operator pins each manifest entry to the SHA-256 of two canonical
//! definitions. A server can list one definition with another key order or
//! layout, so the digest hashes the canonical form, not the bytes on the
//! wire. Two definitions that parse to equal JSON values give one text.
//!
//! The canonical text is the JSON Canonicalization Scheme of RFC 8785
//! (JCS). So an operator can compute a pin with any JCS tool and
//! `sha256sum`. The rules, in full:
//!
//! - No whitespace appears between tokens.
//! - The members of an object sort by key, in ascending order of the UTF-16
//!   code units of the key. Each key appears once. A parse keeps the last
//!   of two equal keys, so the text never holds a duplicate.
//! - An array keeps its order.
//! - `true`, `false` and `null` are written as such.
//! - A string is written between double quotes. `"` and `\` take a
//!   backslash. The controls U+0008, U+0009, U+000A, U+000C and U+000D are
//!   written `\b`, `\t`, `\n`, `\f` and `\r`. Every other control below
//!   U+0020 is written `\u00XX`, with lowercase hex. Every other character,
//!   `/`, U+007F and non-ASCII included, is written as its raw UTF-8 bytes.
//!   No Unicode normalization applies, so NFC and NFD text differ.
//! - Every number is read as an IEEE 754 double and written as ECMAScript
//!   `Number.prototype.toString` writes it. So `1.0`, `1e0` and `1` share
//!   the text `1`, and `-0` reads as `0`. A double with an exponent from
//!   -6 to 20 is written in plain decimal. Any other double is written as
//!   the shortest digits, `e`, a sign and the exponent, such as `1e+21` or
//!   `1.5e-7`. An integer above 2^53 loses its low digits, as in JCS.
//! - This module computes each form itself, so a new version of a JSON
//!   crate never changes a pin.
//!
//! The form reads a parsed [`Value`], so a number is the double that
//! `serde_json` parsed. Its default parser can round a long decimal one unit
//! in the last place away from a correctly rounded parse. A pin that
//! another JCS tool computed can then differ for such a number. So compute
//! each pin with [`definition_digest`]. The same text always parses to the
//! same double, so a live definition never drifts for this reason.
//!
//! A digest is `sha256:` and the 64 lowercase hex digits of the SHA-256 of
//! the canonical text. The waiver of an imported tool uses the same form.

use std::fmt::Write as _;

use serde_json::{Map, Number, Value};
use sha2::{Digest as _, Sha256};

/// The prefix of every digest of this module.
pub const DIGEST_PREFIX: &str = "sha256:";

/// The length of a digest: the prefix and 64 hex digits.
pub const DIGEST_LEN: usize = DIGEST_PREFIX.len() + 64;

/// The canonical text of `value`, as the module doc defines it.
///
/// ```
/// use autumn_harvest_agent::mcp_import::canonical::canonical_json;
/// use serde_json::json;
///
/// let text = canonical_json(&json!({ "b": [1.0, "x", 1e21], "a": null }));
/// assert_eq!(text, r#"{"a":null,"b":[1,"x",1e+21]}"#);
/// ```
#[must_use]
pub fn canonical_json(value: &Value) -> String {
    let mut out = String::new();
    write_value(&mut out, value);
    out
}

/// The digest of a tool definition: `sha256:` and the hex SHA-256 of its
/// canonical text.
///
/// The definition is the whole tool object that `tools/list` returns, its
/// annotations included. So a changed hint is a changed definition.
#[must_use]
pub fn definition_digest(definition: &Value) -> String {
    digest_of(canonical_json(definition).as_bytes())
}

/// Whether `text` has the form of a digest: `sha256:` and 64 lowercase hex
/// digits.
#[must_use]
pub fn is_digest(text: &str) -> bool {
    text.len() == DIGEST_LEN
        && text.strip_prefix(DIGEST_PREFIX).is_some_and(|hex| {
            hex.bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
}

/// `sha256:` and the lowercase hex SHA-256 of `bytes`.
pub(super) fn digest_of(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut text = String::with_capacity(DIGEST_LEN);
    text.push_str(DIGEST_PREFIX);
    for byte in digest {
        // Writing to a `String` cannot fail.
        let _ = write!(text, "{byte:02x}");
    }
    text
}

/// Append the canonical text of `value` to `out`.
fn write_value(out: &mut String, value: &Value) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => write_number(out, number),
        Value::String(text) => write_string(out, text),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_value(out, item);
            }
            out.push(']');
        }
        Value::Object(map) => write_object(out, map),
    }
}

/// Append the canonical text of an object, its members sorted by the
/// UTF-16 code units of each key.
fn write_object(out: &mut String, map: &Map<String, Value>) {
    let mut members: Vec<(&String, &Value)> = map.iter().collect();
    members.sort_by(|left, right| left.0.encode_utf16().cmp(right.0.encode_utf16()));
    out.push('{');
    for (index, (key, item)) in members.into_iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        write_string(out, key);
        out.push(':');
        write_value(out, item);
    }
    out.push('}');
}

/// Append the canonical text of a number: the double that it reads as.
fn write_number(out: &mut String, number: &Number) {
    match number.as_f64() {
        Some(double) if double.is_finite() => write_double(out, double),
        // A parse never gives a number with no finite double. `null` is
        // the text that JSON writers give a non-finite double.
        _ => out.push_str("null"),
    }
}

/// Append a finite double as ECMAScript `Number.prototype.toString`
/// writes it (ECMA-262, section `Number::toString`, radix 10).
fn write_double(out: &mut String, double: f64) {
    if double == 0.0 {
        out.push('0');
        return;
    }
    if double < 0.0 {
        out.push('-');
    }
    // `{:e}` gives the shortest digits that read back as the same double,
    // as `d.ddde<exp>`. ECMAScript writes the same digits.
    let exp_form = format!("{:e}", double.abs());
    let (mantissa, exponent) = exp_form.split_once('e').unwrap_or((exp_form.as_str(), "0"));
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let exponent: i64 = exponent.parse().unwrap_or(0);
    // ECMAScript names the digit count `k` and the decimal point place `n`:
    // the value is `digits * 10^(n - k)`.
    let k = i64::try_from(digits.len()).unwrap_or(i64::MAX);
    let n = exponent + 1;
    if k <= n && n <= 21 {
        out.push_str(&digits);
        push_zeros(out, n - k);
    } else if 0 < n && n <= 21 {
        let (whole, fraction) = digits.split_at(usize::try_from(n).unwrap_or(0));
        out.push_str(whole);
        out.push('.');
        out.push_str(fraction);
    } else if -6 < n && n <= 0 {
        out.push_str("0.");
        push_zeros(out, -n);
        out.push_str(&digits);
    } else {
        let (first, rest) = digits.split_at(1);
        out.push_str(first);
        if !rest.is_empty() {
            out.push('.');
            out.push_str(rest);
        }
        out.push('e');
        out.push(if n > 0 { '+' } else { '-' });
        let _ = write!(out, "{}", (n - 1).unsigned_abs());
    }
}

/// Append `count` zeros. A count below one appends none.
fn push_zeros(out: &mut String, count: i64) {
    for _ in 0..count {
        out.push('0');
    }
}

/// Append the canonical text of a string.
fn write_string(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            control if u32::from(control) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", u32::from(control));
            }
            other => out.push(other),
        }
    }
    out.push('"');
}
