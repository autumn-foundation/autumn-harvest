//! Cohort algebra and partition bound parsing. Both are pure.

use super::constants::PARTITION_PREFIX;
use jiff::Timestamp;

/// Floor `ts` to the start of its cohort.
///
/// Uses `div_euclid`, not `/`. Rust integer division truncates toward zero.
/// That would round a pre-1970 timestamp *up* into the next cohort, and route
/// an execution's events to the wrong partition. The SQL side
/// (`harvest_event_cohort`) uses `floor()` for the same reason.
///
/// # Panics
///
/// Never for `width_secs >= 1`; a non-positive width is clamped to 1 second
/// rather than dividing by zero. [`EnableOptions::validate`](super::EnableOptions::validate) rejects such a
/// width long before it can reach the database.
#[must_use]
pub fn cohort_start(ts: Timestamp, width_secs: i64) -> Timestamp {
    let width = width_secs.max(1);
    // Floor to the whole second below, as `chrono` did. jiff truncates toward
    // zero, so a negative instant with a fraction moves down one second.
    let seconds = ts.as_second() - i64::from(ts.subsec_nanosecond() < 0);
    let floored = seconds.div_euclid(width) * width;
    Timestamp::new(floored, 0).unwrap_or(Timestamp::MIN)
}

/// The partition table name for a cohort start.
///
/// Encodes the cohort's UTC instant so an operator reading `\dt
/// harvest_events*` can tell at a glance what each partition holds. Unique for
/// any width down to one second.
#[must_use]
pub fn partition_name(cohort_start: Timestamp) -> String {
    format!(
        "{PARTITION_PREFIX}{}",
        cohort_start.strftime("%Y%m%d%H%M%S")
    )
}

/// Extract the baked-in width literal from a `harvest_event_cohort` definition.
///
/// Pure so it can be unit-tested without a database.
#[must_use]
pub fn parse_cohort_width(function_def: &str) -> Option<i64> {
    // ... floor(extract(epoch FROM $1) / 86400) * 86400 ...
    let after = function_def.split("epoch FROM $1) / ").nth(1)?;
    let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
    digits.parse::<i64>().ok().filter(|w| *w > 0)
}

/// Parse a `pg_get_expr(relpartbound, …)` expression into `(lower, upper,
/// is_default)`.
///
/// Postgres renders these as `DEFAULT` or
/// `FOR VALUES FROM (MINVALUE) TO ('2026-08-31 00:00:00+00')`. Pure, so the
/// parsing is unit-tested rather than only exercised through a live catalog.
#[must_use]
pub fn parse_partition_bound(expr: &str) -> (Option<Timestamp>, Option<Timestamp>, bool) {
    let expr = expr.trim();
    if expr.eq_ignore_ascii_case("DEFAULT") {
        return (None, None, true);
    }
    let lower = between(expr, "FROM (", ")").and_then(parse_bound_literal);
    let upper = between(expr, "TO (", ")").and_then(parse_bound_literal);
    (lower, upper, false)
}

pub(super) fn between<'a>(haystack: &'a str, open: &str, close: &str) -> Option<&'a str> {
    let start = haystack.find(open)? + open.len();
    let rest = &haystack[start..];
    let end = rest.find(close)?;
    Some(&rest[..end])
}

/// `MINVALUE`/`MAXVALUE` become `None`; a quoted timestamp is parsed.
fn parse_bound_literal(raw: &str) -> Option<Timestamp> {
    let raw = raw.trim();
    if raw.eq_ignore_ascii_case("MINVALUE") || raw.eq_ignore_ascii_case("MAXVALUE") {
        return None;
    }
    let inner = raw.trim_matches('\'').trim();
    if inner.eq_ignore_ascii_case("-infinity") || inner.eq_ignore_ascii_case("infinity") {
        return None;
    }
    // A space in a jiff format matches zero or more whitespace. `%:::z` reads
    // `+HH`, `+HH:MM` and `+HH:MM:SS`. `%z` reads `+HHMM`.
    for fmt in ["%Y-%m-%d %H:%M:%S%.f %:::z", "%Y-%m-%d %H:%M:%S%.f %z"] {
        if let Ok(ts) = Timestamp::strptime(fmt, inner) {
            return Some(ts);
        }
    }
    jiff::civil::DateTime::strptime("%Y-%m-%d %H:%M:%S%.f", inner)
        .ok()
        .and_then(crate::time::from_utc_datetime)
}
