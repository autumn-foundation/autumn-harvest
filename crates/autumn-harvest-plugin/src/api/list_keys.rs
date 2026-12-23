//! The `GET /workflows` query keys that both backends parse alike.
//!
//! The Postgres list and the SQLite list call [`parse_list_key`] for each
//! of these keys. So a key has one parse, one set of error texts and one
//! status code on both backends. Each backend then reads the parsed
//! [`WorkflowFilters`] with its own store.

use super::list_filters::{WorkflowFilters, WorkflowSortOrder};
use autumn_web::error::AutumnError;
use serde_json::Value;

/// Parse one query key of `GET /workflows` into `filters`.
///
/// Returns `Ok(false)` for a key that this function does not parse. Each
/// backend decides what such a key means.
///
/// # Errors
///
/// Returns a `400` that names the key and the value when the value does
/// not parse.
#[allow(clippy::too_many_lines)]
pub fn parse_list_key(
    filters: &mut WorkflowFilters,
    key: &str,
    value: &str,
) -> Result<bool, AutumnError> {
    match key {
        "search_attr" => {
            let (raw_key, raw_val) = value.split_once(':').ok_or_else(|| {
                AutumnError::bad_request_msg(format!(
                    "invalid search_attr '{value}'; expected 'key:value'"
                ))
            })?;
            let attr_key = raw_key.trim();
            if attr_key.is_empty() {
                return Err(AutumnError::bad_request_msg(format!(
                    "search_attr '{value}' is missing a key"
                )));
            }
            let mut object = serde_json::Map::with_capacity(1);
            object.insert(attr_key.to_string(), Value::String(raw_val.to_string()));
            filters.search_attrs.push(Value::Object(object));
        }
        // Typed comparison/set predicates. Repeatable; ANDed.
        "search_attr_filter" => {
            let predicate = super::workflow_list::parse_search_attr_filter(value)?;
            filters.search_attr_predicates.push(predicate);
        }
        "filter" => {
            // An empty value is absent, the same as `state=` or `owner=`.
            if value.trim().is_empty() {
                return Ok(true);
            }
            // The index rule reads all values together, after the loop.
            let expr = crate::visibility_query::parse_unanchored(value).map_err(|message| {
                AutumnError::bad_request_msg(format!("invalid filter: {message}"))
            })?;
            // The predicate limit applies to the request, not to each value.
            let total = filters
                .filter
                .iter()
                .chain(std::iter::once(&expr))
                .map(crate::visibility_query::predicate_count)
                .sum::<usize>();
            if total > crate::visibility_query::MAX_PREDICATES {
                return Err(AutumnError::bad_request_msg(format!(
                    "invalid filter: the filter values hold more than {} predicates",
                    crate::visibility_query::MAX_PREDICATES
                )));
            }
            filters.filter.push(expr);
        }
        "failure_cause" => {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                filters.failure_cause = Some(trimmed.to_string());
            }
        }
        "start_source" => {
            // Bounded provenance filter. Accept any known `StartSource` variant or the literal
            // "unknown" (matches NULL / pre-upgrade rows). A blank/whitespace-only value is
            // treated as absent (no filter), matching the state/workflow_name/ owner siblings.
            // A non-empty *invalid* value is rejected with a 400 (never a silent empty match,
            // never a 500). `from_str` maps unrecognized input to `Unknown`, so a non-"unknown"
            // value that parses to `Unknown` is an invalid source string.
            let trimmed = value.trim().to_ascii_lowercase();
            if !trimmed.is_empty() {
                let parsed = autumn_harvest::StartSource::from_str(&trimmed);
                if parsed == autumn_harvest::StartSource::Unknown && trimmed != "unknown" {
                    return Err(AutumnError::bad_request_msg(format!(
                        "invalid start_source '{trimmed}'; expected a known source or 'unknown'"
                    )));
                }
                filters.start_source = Some(trimmed);
            }
        }
        "min_history_events" => {
            let parsed = value.trim().parse::<u64>().map_err(|_| {
                AutumnError::bad_request_msg(format!(
                    "invalid min_history_events '{value}'; expected a non-negative integer"
                ))
            })?;
            filters.min_history_events = Some(parsed);
        }
        "history_bloat_min_events" => {
            // Deliberately a distinct query param from `min_history_events` above — see the
            // field doc comment on `WorkflowFilters::history_bloat_min_events`.
            let parsed = value.trim().parse::<u64>().map_err(|_| {
                AutumnError::bad_request_msg(format!(
                    "invalid history_bloat_min_events '{value}'; expected a non-negative integer"
                ))
            })?;
            filters.history_bloat_min_events = Some(parsed);
        }
        // ── Time-range, prefix, and pagination params ────────
        "started_after" => {
            let dt = autumn_harvest::time::parse::rfc3339(value.trim()).map_err(|_| {
                AutumnError::bad_request_msg(format!(
                    "invalid started_after '{value}'; expected RFC 3339 (e.g. 2026-01-01T00:00:00Z)"
                ))
            })?;
            filters.started_after = Some(dt);
        }
        "started_before" => {
            let dt = autumn_harvest::time::parse::rfc3339(value.trim())
                .map_err(|_| {
                    AutumnError::bad_request_msg(format!(
                        "invalid started_before '{value}'; expected RFC 3339 (e.g. 2026-01-01T00:00:00Z)"
                    ))
                })?;
            filters.started_before = Some(dt);
        }
        "exec_id_prefix" => {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                filters.exec_id_prefix = Some(trimmed.to_string());
            }
        }
        "order" => {
            filters.order = match value.trim().to_ascii_lowercase().as_str() {
                "asc" => WorkflowSortOrder::Asc,
                "desc" => WorkflowSortOrder::Desc,
                other => {
                    return Err(AutumnError::bad_request_msg(format!(
                        "invalid order '{other}'; expected 'asc' or 'desc'"
                    )));
                }
            };
            filters.paginated = true;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// Check the index rule on all the `filter` values of a request together.
/// Both backends call it after the parse.
///
/// # Errors
///
/// Returns a `400` when a filter with `OR` has a branch that no index
/// serves.
pub fn check_filter_anchor(filters: &WorkflowFilters) -> Result<(), AutumnError> {
    crate::visibility_query::check_anchor(&filters.filter)
        .map_err(|message| AutumnError::bad_request_msg(format!("invalid filter: {message}")))
}

/// Refuse the key combinations that no discovery path of `GET /workflows`
/// serves. Both backends call it after the parse.
///
/// `no_progress_minutes` and `history_bloat_min_events` sort by different
/// values, so one of them would drop the other filter. The history size
/// sort has no keyset cursor, so it refuses the pagination keys.
///
/// # Errors
///
/// Returns a `400` that names the combination.
pub fn check_discovery_paths(
    no_progress: bool,
    history_bloat: bool,
    paginated: bool,
) -> Result<(), AutumnError> {
    if no_progress && history_bloat {
        return Err(AutumnError::bad_request_msg(
            "no_progress_minutes and history_bloat_min_events are two separate discovery paths \
             (stalled-workflow vs. history-bloat) and cannot be combined in one request",
        ));
    }
    if history_bloat && paginated {
        return Err(AutumnError::bad_request_msg(
            "history_bloat_min_events is not supported together with cursor/page_size/order \
             pagination; results are sorted by current history size, which has no keyset \
             cursor",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::check_discovery_paths;

    /// Each discovery path alone passes. The two paths together, and the
    /// history size path with a pagination key, answer `400`.
    #[test]
    fn the_discovery_paths_refuse_each_combination() {
        for (no_progress, history_bloat, paginated) in [
            (false, false, false),
            (false, false, true),
            (true, false, false),
            (true, false, true),
            (false, true, false),
        ] {
            assert!(
                check_discovery_paths(no_progress, history_bloat, paginated).is_ok(),
                "{no_progress} {history_bloat} {paginated}"
            );
        }
        for (no_progress, paginated, text) in [
            (true, false, "two separate discovery paths"),
            (true, true, "two separate discovery paths"),
            (false, true, "no keyset cursor"),
        ] {
            let error = check_discovery_paths(no_progress, true, paginated).unwrap_err();
            assert!(error.to_string().contains(text), "{error}");
        }
    }
}
