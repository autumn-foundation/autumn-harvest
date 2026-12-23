//! The filter expressions of a run list: search attribute tests and column
//! tests, joined with `AND` and `OR`.
//!
//! The Postgres list reads the same tests from the `search_attr_filter` and
//! `filter` keys. Each test here has the meaning of its Postgres twin:
//!
//! - An equality matches a stored scalar of the same JSON type. Numbers
//!   compare as numbers, so `1` matches `1.0`. A string never matches a
//!   number.
//! - A comparison holds only for a stored number.
//! - A negation holds only when the key exists.
//! - A row whose attributes are not a JSON object has no attributes.
//!
//! The grammar has no `NOT`. So a column that is NULL fails its test, as an
//! unknown SQL result fails the Postgres `WHERE`.

use jiff::Timestamp;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::visibility::{Param, bind, search_attr_value_test};

/// A comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterCmp {
    /// `>`
    Gt,
    /// `>=`
    Gte,
    /// `<`
    Lt,
    /// `<=`
    Lte,
}

impl FilterCmp {
    const fn sql(self) -> &'static str {
        match self {
            Self::Gt => ">",
            Self::Gte => ">=",
            Self::Lt => "<",
            Self::Lte => "<=",
        }
    }
}

/// A text column that a filter tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterColumn {
    /// The state of the run.
    State,
    /// The workflow name.
    WorkflowName,
    /// The business workflow id.
    WorkflowId,
    /// The triage owner.
    Owner,
    /// The triage severity.
    Severity,
}

impl FilterColumn {
    /// The SQL of the column. Each file has `state` and `workflow_name`.
    /// The other columns are optional, so `column` gives `NULL` when the
    /// file lacks one.
    fn sql(self, column: &impl Fn(&str) -> String) -> String {
        match self {
            Self::State => "state".to_owned(),
            Self::WorkflowName => "workflow_name".to_owned(),
            Self::WorkflowId => column("workflow_id"),
            Self::Owner => column("owner"),
            Self::Severity => column("severity"),
        }
    }
}

/// One filter expression.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterExpr {
    /// Each child holds.
    And(Vec<Self>),
    /// At least one child holds.
    Or(Vec<Self>),
    /// The search attribute `key` equals `value`.
    AttrEq {
        /// The top-level key.
        key: String,
        /// A JSON string, number, boolean or `null`.
        value: Value,
    },
    /// The search attribute `key` exists and does not equal `value`.
    AttrNe {
        /// The top-level key.
        key: String,
        /// A JSON string, number, boolean or `null`.
        value: Value,
    },
    /// The search attribute `key` equals one of `values`.
    AttrIn {
        /// The top-level key.
        key: String,
        /// JSON strings, numbers, booleans or `null`.
        values: Vec<Value>,
    },
    /// The search attribute `key` is a number, and `op` holds against
    /// `value`.
    AttrCmp {
        /// The top-level key.
        key: String,
        /// The operator.
        op: FilterCmp,
        /// A finite JSON number.
        value: Value,
    },
    /// The search attribute `key` exists, with any value.
    AttrExists {
        /// The top-level key.
        key: String,
    },
    /// The column equals one of `values`. One value is an equality.
    ColumnIn {
        /// The column.
        column: FilterColumn,
        /// The values.
        values: Vec<String>,
    },
    /// The column holds a value other than `value`.
    ColumnNe {
        /// The column.
        column: FilterColumn,
        /// The value.
        value: String,
    },
    /// The start time of the run against `at`, to the microsecond.
    StartedAt {
        /// The operator.
        op: FilterCmp,
        /// The bound.
        at: Timestamp,
    },
}

impl FilterExpr {
    /// The number of tests in this expression.
    #[must_use]
    pub fn leaves(&self) -> usize {
        match self {
            Self::And(children) | Self::Or(children) => children.iter().map(Self::leaves).sum(),
            _ => 1,
        }
    }
}

/// The SQL term of `expr`. Each value is a bound parameter.
///
/// `column` gives the name of a column, or `NULL` when the file lacks it.
pub fn expr_term(
    column: &impl Fn(&str) -> String,
    params: &mut Vec<Param>,
    expr: &FilterExpr,
) -> SqliteResult<String> {
    let attrs = column("search_attrs");
    Ok(match expr {
        FilterExpr::And(children) | FilterExpr::Or(children) => {
            let joiner = if matches!(expr, FilterExpr::And(_)) {
                " AND "
            } else {
                " OR "
            };
            if children.is_empty() {
                // An empty `AND` holds, and an empty `OR` does not.
                return Ok(if joiner == " AND " { "1" } else { "0" }.to_owned());
            }
            let parts = children
                .iter()
                .map(|child| expr_term(column, params, child))
                .collect::<SqliteResult<Vec<_>>>()?;
            format!("({})", parts.join(joiner))
        }
        FilterExpr::AttrEq { key, value } => {
            let test = search_attr_value_test(params, key, value)?;
            attr_term(params, &attrs, key, Some(&test))
        }
        FilterExpr::AttrNe { key, value } => {
            let test = search_attr_value_test(params, key, value)?;
            let equal = attr_term(params, &attrs, key, Some(&test));
            let present = attr_term(params, &attrs, key, None);
            format!("({present} AND NOT {equal})")
        }
        FilterExpr::AttrIn { key, values } => {
            let tests = values
                .iter()
                .map(|value| search_attr_value_test(params, key, value).map(|t| format!("({t})")))
                .collect::<SqliteResult<Vec<_>>>()?;
            if tests.is_empty() {
                return Ok("0".to_owned());
            }
            attr_term(
                params,
                &attrs,
                key,
                Some(&format!("({})", tests.join(" OR "))),
            )
        }
        FilterExpr::AttrCmp { key, op, value } => {
            let bound = number_param(key, value)?;
            let p = bind(params, bound);
            let test = format!("type IN ('integer', 'real') AND atom {} {p}", op.sql());
            attr_term(params, &attrs, key, Some(&test))
        }
        FilterExpr::AttrExists { key } => attr_term(params, &attrs, key, None),
        FilterExpr::ColumnIn {
            column: which,
            values,
        } => {
            if values.is_empty() {
                return Ok("0".to_owned());
            }
            let any: Vec<String> = values
                .iter()
                .map(|value| {
                    let p = bind(params, Param::Text(value.clone()));
                    format!("cast({p} as blob)")
                })
                .collect();
            format!(
                "cast(+{} as blob) IN ({})",
                which.sql(column),
                any.join(", ")
            )
        }
        FilterExpr::ColumnNe {
            column: which,
            value,
        } => {
            let p = bind(params, Param::Text(value.clone()));
            format!("cast(+{} as blob) <> cast({p} as blob)", which.sql(column))
        }
        FilterExpr::StartedAt { op, at } => {
            // The Postgres bind keeps whole microseconds, as this one does.
            let started = column("started_at");
            let p = bind(params, Param::Integer(at.as_microsecond()));
            format!(
                "(typeof({started}) = 'integer' AND {started} {} {p})",
                op.sql()
            )
        }
    })
}

/// The term that holds when the attributes have the key `key`, and the
/// value of that key passes `test`. No test only asks for the key.
///
/// `json_each` raises on text that is not JSON, and that would fail the
/// whole page. The guard gives such a row no attributes.
pub fn attr_term(params: &mut Vec<Param>, attrs: &str, key: &str, test: Option<&str>) -> String {
    let k = bind(params, Param::Text(key.to_owned()));
    let test = test.map_or_else(String::new, |test| format!(" AND {test}"));
    format!(
        "EXISTS (SELECT 1 FROM json_each(CASE WHEN typeof({attrs}) = 'text' \
         AND json_valid({attrs}) AND json_type({attrs}) = 'object' \
         THEN {attrs} END) WHERE key = {k}{test})"
    )
}

/// The bound of a comparison. SQLite compares an integer and a float
/// exactly, so a float bound of any finite size is safe here.
fn number_param(key: &str, value: &Value) -> SqliteResult<Param> {
    let number = value.as_number().ok_or_else(|| {
        SqliteError::InvalidSearchAttribute(format!("the comparison on `{key}` needs a number"))
    })?;
    if let Some(int) = number.as_i64() {
        return Ok(Param::Integer(int));
    }
    match number.as_f64() {
        Some(float) if float.is_finite() => Ok(Param::Real(float)),
        _ => Err(SqliteError::InvalidSearchAttribute(format!(
            "the comparison on `{key}` needs a finite number"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;
    use serde_json::json;

    use super::{FilterCmp, FilterColumn, FilterExpr, expr_term};
    use crate::visibility::Param;

    /// The runs that `expr` keeps, from a table of five rows.
    fn kept(expr: &FilterExpr) -> Vec<String> {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_executions (exec_id TEXT, state TEXT, workflow_name TEXT, \
             owner TEXT, started_at INTEGER, search_attrs TEXT); \
             INSERT INTO harvest_executions VALUES \
             ('int', 'RUNNING', 'wf', 'alice', 10, '{\"k\": 1}'), \
             ('real', 'RUNNING', 'wf', NULL, 20, '{\"k\": 1.0}'), \
             ('text', 'FAILED', 'wf', 'bob', 30, '{\"k\": \"1\"}'), \
             ('array', 'RUNNING', 'wf', 'alice', NULL, '{\"k\": [1, 2]}'), \
             ('broken', 'RUNNING', 'wf', 'alice', 50, '[\"k\"]');",
        )
        .unwrap();
        let column = |name: &str| name.to_owned();
        let mut params: Vec<Param> = Vec::new();
        let term = expr_term(&column, &mut params, expr).unwrap();
        let sql = format!("SELECT exec_id FROM harvest_executions WHERE {term} ORDER BY rowid");
        let mut statement = conn.prepare(&sql).unwrap();
        let bound: Vec<&dyn rusqlite::ToSql> =
            params.iter().map(|p| p as &dyn rusqlite::ToSql).collect();
        statement
            .query_map(bound.as_slice(), |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn key() -> String {
        "k".to_owned()
    }

    /// Each test keeps the rows that its Postgres twin keeps. A number
    /// matches a number of any form, never a string or an array. A row
    /// whose attributes are not an object has no attributes. A column
    /// that is NULL fails `!=`.
    #[test]
    fn each_test_keeps_the_rows_of_its_postgres_twin() {
        let cases = [
            (
                FilterExpr::AttrEq {
                    key: key(),
                    value: json!(1),
                },
                vec!["int", "real"],
            ),
            (
                FilterExpr::AttrEq {
                    key: key(),
                    value: json!("1"),
                },
                vec!["text"],
            ),
            (
                FilterExpr::AttrNe {
                    key: key(),
                    value: json!(1),
                },
                vec!["text", "array"],
            ),
            (
                FilterExpr::AttrIn {
                    key: key(),
                    values: vec![json!("1"), json!(1.0)],
                },
                vec!["int", "real", "text"],
            ),
            (
                FilterExpr::AttrCmp {
                    key: key(),
                    op: FilterCmp::Gte,
                    value: json!(0.5),
                },
                vec!["int", "real"],
            ),
            (
                FilterExpr::AttrExists { key: key() },
                vec!["int", "real", "text", "array"],
            ),
            (
                FilterExpr::ColumnNe {
                    column: FilterColumn::Owner,
                    value: "bob".to_owned(),
                },
                vec!["int", "array", "broken"],
            ),
            (
                FilterExpr::Or(vec![
                    FilterExpr::ColumnIn {
                        column: FilterColumn::State,
                        values: vec!["FAILED".to_owned()],
                    },
                    FilterExpr::StartedAt {
                        op: FilterCmp::Gt,
                        at: jiff::Timestamp::from_microsecond(40).unwrap(),
                    },
                ]),
                vec!["text", "broken"],
            ),
            (
                FilterExpr::And(Vec::new()),
                vec!["int", "real", "text", "array", "broken"],
            ),
            (FilterExpr::Or(Vec::new()), vec![]),
        ];
        for (expr, expected) in cases {
            assert_eq!(kept(&expr), expected, "{expr:?}");
        }
    }

    /// Postgres binds an `IN` list as one array, so its length has no
    /// limit. SQLite limits the depth of an expression to 1000. A list of
    /// 600 values must still prepare and keep the rows of each type.
    #[test]
    fn a_long_in_list_keeps_the_rows_of_its_postgres_twin() {
        let mut values: Vec<_> = (0..300).map(|i| json!(format!("v{i}"))).collect();
        values.extend((2..300).map(|i| json!(i)));
        values.push(json!("1"));
        values.push(json!(1.0));
        let expr = FilterExpr::AttrIn { key: key(), values };
        assert_eq!(kept(&expr), ["int", "real", "text"]);
    }
}
