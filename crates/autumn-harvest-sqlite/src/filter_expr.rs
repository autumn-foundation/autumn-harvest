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
//! A filter number keeps every digit, as Postgres `numeric` does. JSON1
//! reads a stored integer of the `i64` range exactly. So a test on such an
//! integer is exact. JSON1 reads another stored number as the nearest
//! `f64`, and a test on it uses the nearest `f64` of the filter number.
//!
//! The grammar has no `NOT`. So a column that is NULL fails its test, as an
//! unknown SQL result fails the Postgres `WHERE`.

use jiff::Timestamp;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::visibility::{Param, bind};

/// A comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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

/// A scalar that a search attribute test compares with.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum FilterValue {
    /// JSON `null`.
    Null,
    /// A JSON boolean.
    Bool(bool),
    /// A JSON string.
    Text(String),
    /// A number as decimal text, such as `12`, `-0.5` or `1.5e4`. The text
    /// keeps every digit, so no bound rounds before the test.
    Number(String),
}

impl FilterValue {
    /// The scalar of a JSON value. An array or an object gives `None`.
    #[must_use]
    pub fn from_json(value: &Value) -> Option<Self> {
        Some(match value {
            Value::Null => Self::Null,
            Value::Bool(flag) => Self::Bool(*flag),
            Value::String(text) => Self::Text(text.clone()),
            Value::Number(number) => Self::Number(number.to_string()),
            Value::Array(_) | Value::Object(_) => return None,
        })
    }
}

/// One filter expression.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum FilterExpr {
    /// Each child holds.
    And(Vec<Self>),
    /// At least one child holds.
    Or(Vec<Self>),
    /// The search attribute `key` equals `value`.
    AttrEq {
        /// The top-level key.
        key: String,
        /// The value.
        value: FilterValue,
    },
    /// The search attribute `key` exists and does not equal `value`.
    AttrNe {
        /// The top-level key.
        key: String,
        /// The value.
        value: FilterValue,
    },
    /// The search attribute `key` equals one of `values`.
    AttrIn {
        /// The top-level key.
        key: String,
        /// The values.
        values: Vec<FilterValue>,
    },
    /// The search attribute `key` is a number, and `op` holds against
    /// `value`.
    AttrCmp {
        /// The top-level key.
        key: String,
        /// The operator.
        op: FilterCmp,
        /// A finite number as decimal text, such as `12` or `-0.5`.
        value: String,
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
            let test = scalar_in_test(params, key, std::slice::from_ref(value))?;
            attr_term(params, &attrs, key, Some(&test))
        }
        FilterExpr::AttrNe { key, value } => {
            let test = scalar_in_test(params, key, std::slice::from_ref(value))?;
            let equal = attr_term(params, &attrs, key, Some(&test));
            let present = attr_term(params, &attrs, key, None);
            format!("({present} AND NOT {equal})")
        }
        FilterExpr::AttrIn { key, values } => {
            if values.is_empty() {
                return Ok("0".to_owned());
            }
            let test = scalar_in_test(params, key, values)?;
            attr_term(params, &attrs, key, Some(&test))
        }
        FilterExpr::AttrCmp { key, op, value } => {
            let test = number_cmp_test(params, key, *op, value)?;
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

/// The test on the `type` and the `atom` of a `json_each` row that holds
/// when the value equals one of `values`.
///
/// Each type of value is one `IN` list. An `OR` branch for each value would
/// deepen the expression, and SQLite refuses a depth over 1000. Postgres
/// binds the list as one array, so its length has no limit.
pub fn scalar_in_test(
    params: &mut Vec<Param>,
    key: &str,
    values: &[FilterValue],
) -> SqliteResult<String> {
    let mut types = Vec::new();
    let mut texts = Vec::new();
    let mut integers = Vec::new();
    let mut reals = Vec::new();
    for value in values {
        match value {
            FilterValue::Null => types.push("'null'"),
            FilterValue::Bool(true) => types.push("'true'"),
            FilterValue::Bool(false) => types.push("'false'"),
            FilterValue::Text(text) => texts.push(bind(params, Param::Text(text.clone()))),
            FilterValue::Number(text) => match equality_param(key, text)? {
                param @ Param::Integer(_) => integers.push(bind(params, param)),
                param => reals.push(bind(params, param)),
            },
        }
    }
    let mut branches = Vec::new();
    if !types.is_empty() {
        branches.push(format!("type IN ({})", types.join(", ")));
    }
    if !texts.is_empty() {
        branches.push(format!("type = 'text' AND atom IN ({})", texts.join(", ")));
    }
    if !integers.is_empty() {
        // SQLite compares an integer and a float exactly. So an integer
        // matches a stored float of the same value, as `1` matches `1.0`.
        branches.push(format!(
            "type IN ('integer', 'real') AND atom IN ({})",
            integers.join(", ")
        ));
    }
    if !reals.is_empty() {
        // An exact integer never equals a number with a fraction, so only
        // a stored float compares with the nearest float.
        branches.push(format!("type = 'real' AND atom IN ({})", reals.join(", ")));
    }
    Ok(match branches.as_slice() {
        [] => "0".to_owned(),
        [one] => one.clone(),
        _ => format!("(({}))", branches.join(") OR (")),
    })
}

/// The parameter that an equality on the number `text` binds.
///
/// An integer of the `i64` range binds exactly. Another number binds its
/// nearest float. JSON1 reads a stored integer outside the `i64` range as
/// a float, which cannot tell neighbouring values apart. A filter at that
/// size would match the wrong runs. So a filter of magnitude 2^63 or more
/// is refused.
fn equality_param(key: &str, text: &str) -> SqliteResult<Param> {
    let number = Decimal::parse(text).ok_or_else(|| {
        SqliteError::InvalidSearchAttribute(format!(
            "the filter on `{key}` needs a finite number, not `{text}`"
        ))
    })?;
    if let Some(int) = number.as_i64() {
        return Ok(Param::Integer(int));
    }
    if number.nearest.abs() < I64_RANGE_EDGE {
        return Ok(Param::Real(number.nearest));
    }
    Err(SqliteError::InvalidSearchAttribute(format!(
        "the filter on `{key}` is outside the 64-bit signed range"
    )))
}

/// 2^63, the first magnitude outside the `i64` range. A float holds it exactly.
const I64_RANGE_EDGE: f64 = 9_223_372_036_854_775_808.0;

/// The test that holds when the value is a number and `op` holds against
/// the number `text`.
///
/// A bound that is an integer of the `i64` range binds exactly. Another
/// bound compares with a stored integer through the next integer on the
/// side of `op`, so the test stays exact. It compares with a stored float
/// through its nearest float.
fn number_cmp_test(
    params: &mut Vec<Param>,
    key: &str,
    op: FilterCmp,
    text: &str,
) -> SqliteResult<String> {
    let number = Decimal::parse(text).ok_or_else(|| {
        SqliteError::InvalidSearchAttribute(format!(
            "the comparison on `{key}` needs a finite number, not `{text}`"
        ))
    })?;
    if let Some(int) = number.as_i64() {
        let p = bind(params, Param::Integer(int));
        return Ok(format!(
            "type IN ('integer', 'real') AND atom {} {p}",
            op.sql()
        ));
    }
    // An integer holds `> x` and `<= x` exactly when it holds them against
    // the floor of `x`. It holds `>= x` and `< x` against the ceiling.
    let edge = match op {
        FilterCmp::Gt | FilterCmp::Lte => number.floor(),
        FilterCmp::Gte | FilterCmp::Lt => number.ceil(),
    };
    let above = matches!(op, FilterCmp::Gt | FilterCmp::Gte);
    let integer = match edge {
        Edge::At(int) => {
            let p = bind(params, Param::Integer(int));
            Some(format!("type = 'integer' AND atom {} {p}", op.sql()))
        }
        // A bound past the range holds for each `i64` on one side and for
        // none on the other.
        Edge::Above if above => None,
        Edge::Below if !above => None,
        Edge::Above | Edge::Below => Some("type = 'integer'".to_owned()),
    };
    let p = bind(params, Param::Real(number.nearest));
    let real = format!("type = 'real' AND atom {} {p}", op.sql());
    Ok(integer.map_or_else(
        || real.clone(),
        |integer| format!("(({integer}) OR ({real}))"),
    ))
}

/// The place of an integer bound against the `i64` range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Edge {
    /// Below `i64::MIN`.
    Below,
    /// An integer of the range.
    At(i64),
    /// Above `i64::MAX`.
    Above,
}

/// A finite decimal number, read exactly from its text.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Decimal {
    /// The number is below zero.
    negative: bool,
    /// The magnitude of the integer part. `None` when it has more than 38
    /// digits, which is far outside the `i64` range.
    whole: Option<u128>,
    /// The number has a fraction other than zero.
    fraction: bool,
    /// The nearest float.
    nearest: f64,
}

/// The most digits that a `u128` holds for each value.
const MAX_WHOLE_DIGITS: i64 = 38;

impl Decimal {
    /// Read `text`, in the grammar of a Rust float: an optional sign,
    /// digits with an optional point, and an optional exponent. A number
    /// that is not finite as a float gives `None`.
    fn parse(text: &str) -> Option<Self> {
        let nearest = text.parse::<f64>().ok().filter(|f| f.is_finite())?;
        let (negative, unsigned) = match text.as_bytes().first()? {
            b'-' => (true, &text[1..]),
            b'+' => (false, &text[1..]),
            _ => (false, text),
        };
        let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, Some(exponent)),
            None => (unsigned, None),
        };
        let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        // The float parse checks the grammar. So the text holds digits only,
        // and an exponent that fails to parse is too large for an `i64`.
        if !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
            return None;
        }
        let exponent = exponent.map_or(0, |e| {
            e.parse::<i64>().unwrap_or_else(|_| {
                if e.starts_with('-') {
                    i64::MIN
                } else {
                    i64::MAX
                }
            })
        });
        // The value is `digits` times ten to the power `scale`.
        let all = format!("{int}{frac}");
        let digits = all.trim_start_matches('0');
        let trimmed = digits.trim_end_matches('0');
        if trimmed.is_empty() {
            return Some(Self {
                negative: false,
                whole: Some(0),
                fraction: false,
                nearest,
            });
        }
        let zeros = i64::try_from(digits.len() - trimmed.len()).ok()?;
        let frac_len = i64::try_from(frac.len()).ok()?;
        let scale = exponent.saturating_sub(frac_len).saturating_add(zeros);
        let len = i64::try_from(trimmed.len()).ok()?;
        // The number of digits before the point.
        let int_len = len.saturating_add(scale);
        let whole = if int_len <= 0 {
            Some(0)
        } else if int_len > MAX_WHOLE_DIGITS {
            None
        } else if scale >= 0 {
            let power = 10_u128.pow(u32::try_from(scale).ok()?);
            Some(trimmed.parse::<u128>().ok()? * power)
        } else {
            trimmed[..usize::try_from(int_len).ok()?]
                .parse::<u128>()
                .ok()
        };
        Some(Self {
            negative,
            whole,
            fraction: scale < 0,
            nearest,
        })
    }

    /// The number as an `i64`, when it is an integer of that range.
    fn as_i64(&self) -> Option<i64> {
        if self.fraction {
            return None;
        }
        match self.floor() {
            Edge::At(int) => Some(int),
            Edge::Below | Edge::Above => None,
        }
    }

    /// The largest integer at or below the number.
    fn floor(&self) -> Edge {
        self.integer(self.negative && self.fraction)
    }

    /// The smallest integer at or above the number.
    fn ceil(&self) -> Edge {
        self.integer(!self.negative && self.fraction)
    }

    /// The integer part, one step away from zero when `away` is set.
    fn integer(&self, away: bool) -> Edge {
        let outside = if self.negative {
            Edge::Below
        } else {
            Edge::Above
        };
        // The magnitude has at most 38 digits, so `i128` holds it plus one.
        let Some(magnitude) = self.whole.and_then(|w| i128::try_from(w).ok()) else {
            return outside;
        };
        let magnitude = magnitude + i128::from(away);
        let signed = if self.negative { -magnitude } else { magnitude };
        i64::try_from(signed).map_or(outside, Edge::At)
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use super::{Decimal, Edge, FilterCmp, FilterColumn, FilterExpr, FilterValue, expr_term};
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

    fn num(text: &str) -> FilterValue {
        FilterValue::Number(text.to_owned())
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
                    value: num("1"),
                },
                vec!["int", "real"],
            ),
            (
                FilterExpr::AttrEq {
                    key: key(),
                    value: FilterValue::Text("1".to_owned()),
                },
                vec!["text"],
            ),
            (
                FilterExpr::AttrNe {
                    key: key(),
                    value: num("1"),
                },
                vec!["text", "array"],
            ),
            (
                FilterExpr::AttrIn {
                    key: key(),
                    values: vec![FilterValue::Text("1".to_owned()), num("1.0")],
                },
                vec!["int", "real", "text"],
            ),
            (
                FilterExpr::AttrCmp {
                    key: key(),
                    op: FilterCmp::Gte,
                    value: "0.5".to_owned(),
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
        let mut values: Vec<_> = (0..300)
            .map(|i| FilterValue::Text(format!("v{i}")))
            .collect();
        values.extend((2..300).map(|i| num(&i.to_string())));
        values.push(FilterValue::Text("1".to_owned()));
        values.push(num("1.0"));
        let expr = FilterExpr::AttrIn { key: key(), values };
        assert_eq!(kept(&expr), ["int", "real", "text"]);
    }

    /// A bound keeps every digit against a stored integer, which JSON1
    /// reads exactly. A stored float compares with the nearest float of
    /// the bound, because JSON1 rounded the stored text in the same way.
    #[test]
    fn a_bound_keeps_every_digit_against_a_stored_integer() {
        let long = "1.00000000000000000001";
        let cmp = |op| FilterExpr::AttrCmp {
            key: key(),
            op,
            value: long.to_owned(),
        };
        assert_eq!(kept(&cmp(FilterCmp::Gte)), ["real"]);
        assert_eq!(kept(&cmp(FilterCmp::Gt)), Vec::<String>::new());
        assert_eq!(kept(&cmp(FilterCmp::Lt)), ["int"]);
        assert_eq!(kept(&cmp(FilterCmp::Lte)), ["int", "real"]);
        let eq = FilterExpr::AttrEq {
            key: key(),
            value: num(long),
        };
        assert_eq!(kept(&eq), ["real"]);
        let int = |text: &str| FilterExpr::AttrEq {
            key: key(),
            value: num(text),
        };
        assert_eq!(kept(&int("1.000")), ["int", "real"]);
        assert_eq!(kept(&int("0.1e1")), ["int", "real"]);
        assert_eq!(kept(&int("+1")), ["int", "real"]);
    }

    /// The exact read gives the floor and the ceiling of each number, and
    /// marks a bound outside the `i64` range.
    #[test]
    fn a_decimal_reads_its_integer_neighbours_exactly() {
        let edges = |text: &str| {
            let number = Decimal::parse(text).unwrap();
            (number.floor(), number.ceil(), number.as_i64())
        };
        assert_eq!(edges("12"), (Edge::At(12), Edge::At(12), Some(12)));
        assert_eq!(edges("-0.5"), (Edge::At(-1), Edge::At(0), None));
        assert_eq!(edges(".5"), (Edge::At(0), Edge::At(1), None));
        assert_eq!(edges("5."), (Edge::At(5), Edge::At(5), Some(5)));
        assert_eq!(edges("1.5e1"), (Edge::At(15), Edge::At(15), Some(15)));
        assert_eq!(edges("-0.0"), (Edge::At(0), Edge::At(0), Some(0)));
        assert_eq!(edges("1e-30"), (Edge::At(0), Edge::At(1), None));
        assert_eq!(
            edges("9007199254740993.0"),
            (
                Edge::At(9_007_199_254_740_993),
                Edge::At(9_007_199_254_740_993),
                Some(9_007_199_254_740_993)
            )
        );
        assert_eq!(
            edges("-9223372036854775808"),
            (Edge::At(i64::MIN), Edge::At(i64::MIN), Some(i64::MIN))
        );
        assert_eq!(
            edges("9223372036854775807.5"),
            (Edge::At(i64::MAX), Edge::Above, None)
        );
        assert_eq!(edges("1e300"), (Edge::Above, Edge::Above, None));
        assert_eq!(edges("-1e300"), (Edge::Below, Edge::Below, None));
        assert_eq!(
            edges("1e-99999999999999999999"),
            (Edge::At(0), Edge::At(1), None)
        );
        for bad in ["", "-", "inf", "NaN", "1e400", "0x10", "1_0", "e5"] {
            assert!(Decimal::parse(bad).is_none(), "{bad}");
        }
    }
}
