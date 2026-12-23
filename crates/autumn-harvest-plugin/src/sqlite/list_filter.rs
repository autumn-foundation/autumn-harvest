//! The search attribute keys of `GET /workflows` on SQLite.
//!
//! The shared parse reads `search_attr`, `search_attr_filter` and `filter`
//! into [`WorkflowFilters`]. This module translates the parsed tests into
//! the filter expressions of the SQLite list, in one place. The SQLite
//! crate compiles them to SQL, with the meaning of the Postgres SQL.

use autumn_harvest_sqlite::{ExecutionFilter, FilterCmp, FilterColumn, FilterExpr};
use serde_json::Value;

use crate::api::{CmpOp, SearchAttrPredicate, WorkflowFilters};
use crate::visibility_query::{Expr, JsonText, Leaf, SystemField, SystemTest};

/// Add the search attribute tests of `filters` to `filter`.
///
/// A `search_attr` value is a string equality. A `search_attr_filter` value
/// and a `filter` value are each one expression. All of them combine with
/// AND. The canary names that a `filter` names with `=` or `IN` stay in the
/// list, as on Postgres.
pub(super) fn apply(filters: &WorkflowFilters, filter: &mut ExecutionFilter) {
    for object in &filters.search_attrs {
        if let Value::Object(fields) = object {
            for (key, value) in fields {
                filter.search_attributes.push((key.clone(), value.clone()));
            }
        }
    }
    for predicate in &filters.search_attr_predicates {
        filter.expressions.push(attr(predicate));
    }
    for expr in &filters.filter {
        filter.expressions.push(translate(expr));
    }
    filter.canary_names = filters
        .filter
        .iter()
        .flat_map(crate::visibility_query::workflow_names)
        .filter(|name| autumn_harvest::canary::is_canary_workflow(name))
        .collect();
}

/// The SQLite expression of a parsed `filter` value.
fn translate(expr: &Expr) -> FilterExpr {
    match expr {
        Expr::And(children) => FilterExpr::And(children.iter().map(translate).collect()),
        Expr::Or(children) => FilterExpr::Or(children.iter().map(translate).collect()),
        Expr::Leaf(Leaf::Attr(predicate)) => attr(predicate),
        Expr::Leaf(Leaf::System(field, test)) => system(*field, test),
    }
}

/// The SQLite expression of one search attribute test.
fn attr(predicate: &SearchAttrPredicate) -> FilterExpr {
    match predicate {
        SearchAttrPredicate::Eq { key, value } => FilterExpr::AttrEq {
            key: key.clone(),
            value: json(value),
        },
        SearchAttrPredicate::Ne { key, value } => FilterExpr::AttrNe {
            key: key.clone(),
            value: json(value),
        },
        SearchAttrPredicate::Cmp { key, op, value } => FilterExpr::AttrCmp {
            key: key.clone(),
            op: cmp(*op),
            value: number(value),
        },
        SearchAttrPredicate::In { key, values } => FilterExpr::AttrIn {
            key: key.clone(),
            values: values.iter().map(json).collect(),
        },
        SearchAttrPredicate::Exists { key } => FilterExpr::AttrExists { key: key.clone() },
    }
}

/// The SQLite expression of one column test.
///
/// The grammar gives `started_at` only a comparison, and each other column
/// only `=`, `!=` and `IN`. So the two remaining pairs never occur. Each
/// maps to an empty `OR`, which matches no run.
fn system(field: SystemField, test: &SystemTest) -> FilterExpr {
    let column = match field {
        SystemField::State => FilterColumn::State,
        SystemField::WorkflowName => FilterColumn::WorkflowName,
        SystemField::WorkflowId => FilterColumn::WorkflowId,
        SystemField::Owner => FilterColumn::Owner,
        SystemField::Severity => FilterColumn::Severity,
        SystemField::StartedAt => {
            return match test {
                SystemTest::Cmp(op, at) => FilterExpr::StartedAt {
                    op: cmp(*op),
                    at: *at,
                },
                SystemTest::Eq(_) | SystemTest::Ne(_) | SystemTest::In(_) => {
                    FilterExpr::Or(Vec::new())
                }
            };
        }
    };
    match test {
        SystemTest::Eq(value) => FilterExpr::ColumnIn {
            column,
            values: vec![value.clone()],
        },
        SystemTest::Ne(value) => FilterExpr::ColumnNe {
            column,
            value: value.clone(),
        },
        SystemTest::In(values) => FilterExpr::ColumnIn {
            column,
            values: values.clone(),
        },
        SystemTest::Cmp(..) => FilterExpr::Or(Vec::new()),
    }
}

const fn cmp(op: CmpOp) -> FilterCmp {
    match op {
        CmpOp::Gt => FilterCmp::Gt,
        CmpOp::Gte => FilterCmp::Gte,
        CmpOp::Lt => FilterCmp::Lt,
        CmpOp::Lte => FilterCmp::Lte,
    }
}

/// The JSON value of a parsed scalar. The parse writes valid JSON, so the
/// fallback to `null` does not occur.
fn json(text: &JsonText) -> Value {
    serde_json::from_str(&text.to_string()).unwrap_or(Value::Null)
}

/// The number of a validated comparison bound. An integer stays exact.
/// Another number becomes the nearest float, which the parse checked is
/// finite.
fn number(text: &str) -> Value {
    let text = text.strip_prefix('+').unwrap_or(text);
    if let Ok(int) = text.parse::<i64>() {
        return Value::from(int);
    }
    text.parse::<f64>()
        .ok()
        .and_then(serde_json::Number::from_f64)
        .map_or(Value::Null, Value::Number)
}
