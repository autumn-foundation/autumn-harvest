//! The stored rows of the batch operations.
//!
//! A batch filter names a set of runs by state, by workflow type and by
//! search attributes. Postgres matches each search attribute predicate with
//! the `jsonb` containment operator `@>`. `SQLite` has no such operator, so
//! [`json_contains`] gives the same answer in Rust. The state and type
//! filters stay in SQL.

use autumn_harvest::ExecutionId;
use rusqlite::{Connection, params};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

/// One run that a batch filter matches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    /// The run.
    pub exec: ExecutionId,
    /// Its workflow type.
    pub workflow_name: String,
    /// Its stored state.
    pub state: String,
}

/// The runs that a batch filter matches, in `exec_id` order. The state of
/// each run is one of `states`.
///
/// The read stops after `limit` matches, when `limit` is set. A run with no
/// search attributes matches no search attribute predicate, as a NULL
/// column does on Postgres.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for an
/// unreadable row.
pub fn targets(
    conn: &Connection,
    states: &[String],
    workflow_name: Option<&str>,
    search_attrs: &[Value],
    limit: Option<usize>,
) -> SqliteResult<Vec<Target>> {
    let states = serde_json::to_string(states)?;
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id, workflow_name, state, search_attrs FROM harvest_executions \
         WHERE state IN (SELECT value FROM json_each(?1)) \
           AND (?2 IS NULL OR workflow_name = ?2) \
         ORDER BY exec_id",
    )?;
    let mut rows = stmt.query(params![states, workflow_name])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        if limit.is_some_and(|limit| out.len() >= limit) {
            break;
        }
        let attrs: Option<String> = row.get(3)?;
        if !search_attrs.is_empty() {
            let Some(attrs) = attrs else { continue };
            let attrs: Value =
                serde_json::from_str(&attrs).map_err(|_| SqliteError::corrupt("search_attrs"))?;
            if !search_attrs
                .iter()
                .all(|predicate| json_contains(&attrs, predicate))
            {
                continue;
            }
        }
        let exec: String = row.get(0)?;
        out.push(Target {
            exec: exec.parse().map_err(|_| SqliteError::corrupt("exec_id"))?,
            workflow_name: row.get(1)?,
            state: row.get(2)?,
        });
    }
    Ok(out)
}

/// Whether `doc` contains `pattern`, as the Postgres `jsonb` operator `@>`
/// decides it.
///
/// - An object contains an object when each key of the pattern is present
///   and its value contains the pattern value.
/// - An array contains an array when each pattern element is contained by
///   some element of the array.
/// - A top-level array contains a primitive that it holds as an element.
/// - Two primitives contain each other when they are equal. Numbers compare
///   by value, so `1` and `1.0` are equal.
#[must_use]
pub fn json_contains(doc: &Value, pattern: &Value) -> bool {
    match (doc, pattern) {
        (Value::Array(items), pattern) if !pattern.is_array() && !pattern.is_object() => {
            items.iter().any(|item| primitive_eq(item, pattern))
        }
        _ => contains(doc, pattern),
    }
}

/// The containment rule below the top level.
fn contains(doc: &Value, pattern: &Value) -> bool {
    match (doc, pattern) {
        (Value::Object(doc), Value::Object(pattern)) => pattern
            .iter()
            .all(|(key, value)| doc.get(key).is_some_and(|held| contains(held, value))),
        (Value::Array(doc), Value::Array(pattern)) => pattern
            .iter()
            .all(|wanted| doc.iter().any(|held| contains(held, wanted))),
        (Value::Object(_) | Value::Array(_), _) | (_, Value::Object(_) | Value::Array(_)) => false,
        (doc, pattern) => primitive_eq(doc, pattern),
    }
}

/// Equality of two JSON primitives, with numbers compared by value.
fn primitive_eq(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => {
            left == right || matches!((left.as_f64(), right.as_f64()), (Some(l), Some(r)) if l == r)
        }
        _ => left == right,
    }
}

#[cfg(test)]
mod tests {
    use super::json_contains;
    use serde_json::json;

    #[test]
    fn an_object_contains_a_subset_of_its_keys() {
        let doc = json!({ "tenant": "acme", "tier": 1, "tags": ["a", "b"] });
        assert!(json_contains(&doc, &json!({ "tenant": "acme" })));
        assert!(json_contains(&doc, &json!({ "tier": 1.0 })));
        assert!(json_contains(&doc, &json!({ "tags": ["b"] })));
        assert!(json_contains(&doc, &json!({})));
        assert!(!json_contains(&doc, &json!({ "tenant": "other" })));
        assert!(!json_contains(&doc, &json!({ "absent": null })));
        assert!(!json_contains(&doc, &json!({ "tags": "a" })));
    }

    #[test]
    fn nested_values_follow_the_postgres_rules() {
        let doc = json!({ "a": { "b": [1, { "c": 2 }] } });
        assert!(json_contains(&doc, &json!({ "a": { "b": [{ "c": 2 }] } })));
        assert!(!json_contains(&doc, &json!({ "a": { "b": [3] } })));
        assert!(!json_contains(&doc, &json!("a")));
    }

    #[test]
    fn a_top_level_array_contains_a_primitive_element() {
        assert!(json_contains(&json!(["foo", "bar"]), &json!("foo")));
        assert!(!json_contains(&json!([["foo"]]), &json!("foo")));
        assert!(json_contains(&json!(1), &json!(1.0)));
        assert!(!json_contains(&json!(1), &json!("1")));
    }
}
