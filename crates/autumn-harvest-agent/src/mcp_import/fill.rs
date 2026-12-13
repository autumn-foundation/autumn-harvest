//! The params that the harness fills in an imported call (issue #3059).
//!
//! Section 5.1 of `docs/design/DESIGN-2972-4-mcp.md`: the harness fills the
//! precondition and key params, and it refuses a model value for them. A
//! model value for either param could aim the call elsewhere. A key of
//! another call can make the server answer with the effect of that call. A
//! precondition of the model can drop the guard of the write, or aim it at
//! another version.
//!
//! - [`fill`] refuses a call whose model arguments set a filled param, before
//!   the send. It then puts the forward key of the call
//!   ([`ToolContext::effect_key`]) in the key param, and the precondition of
//!   the call ([`ToolContext::precondition`]) in the precondition param.
//! - [`model_schema`] takes both params out of the schema that the model
//!   sees, so the model is not asked to write them.
//!
//! The fill and the refusal are not a decision of the reversibility mode.
//! They make the call of the adapter, as the argument check of the client
//! does. An imported tool is new surface, so they hold in every mode, `Off`
//! included, and no run that registers no imported tool changes.

use serde_json::{Map, Value};

use super::manifest::Entry;
use crate::error::{AgentError, ErrorKind};
use crate::reversibility::Precondition;
use crate::tool::ToolContext;

/// Why the adapter refuses a call before the send.
///
/// Nothing reached the server, so it maps to [`ErrorKind::Refused`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum FillError {
    /// The model arguments set a param that the harness fills. The model
    /// may not give it, whatever its value, a null included.
    #[error("the model set the param {param}, which the harness fills")]
    ModelValue {
        /// The param, as the operator entry names it.
        param: String,
    },
    /// The precondition of the call has a kind that this binary does not
    /// know. The adapter cannot write it, and a call without it could land
    /// unguarded.
    #[error("the precondition for the param {param} has a kind that the harness cannot send")]
    UnknownPrecondition {
        /// The precondition param, as the operator entry names it.
        param: String,
    },
}

impl From<FillError> for AgentError {
    /// A refused fill is [`ErrorKind::Refused`], because the adapter sent
    /// nothing. The error carries the sealed mark of a refusal before the
    /// send, so the harness trusts it with no entry (issue #3060).
    fn from(err: FillError) -> Self {
        Self::new(ErrorKind::Refused, err.to_string()).not_sent()
    }
}

/// The arguments of a call after the fill.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Filled {
    /// The arguments to send: the model arguments plus each filled param.
    pub arguments: Value,
    /// The precondition that the arguments carry in the precondition param,
    /// or `None` when they carry none. The adapter echoes it to the effect
    /// route.
    pub precondition: Option<Precondition>,
}

/// The model `arguments` of a call of the pair of `entry`, with the params
/// that the harness fills.
///
/// With no entry, or with an entry that names neither param, the arguments
/// pass unchanged. Arguments that are not an object pass unchanged too, and
/// the client refuses them before the send.
///
/// - The key param gets [`ToolContext::effect_key`]. That key reads only the
///   run, the step and the call id, so each re-run of the call sends the
///   same key.
/// - The precondition param gets [`ToolContext::precondition`], in its wire
///   form. A call with no precondition sends no precondition param.
///
/// # Errors
///
/// - [`FillError::ModelValue`] when the model arguments hold the key param
///   or the precondition param.
/// - [`FillError::UnknownPrecondition`] for a precondition of a kind that
///   this binary does not know, when the entry names a precondition param.
pub fn fill(
    entry: Option<&Entry>,
    arguments: Value,
    ctx: &ToolContext,
) -> Result<Filled, FillError> {
    let mut arguments = arguments;
    let Some(entry) = entry else {
        return Ok(Filled {
            arguments,
            precondition: None,
        });
    };
    let Some(map) = arguments.as_object_mut() else {
        return Ok(Filled {
            arguments,
            precondition: None,
        });
    };
    let key = entry.key_param();
    let guard = entry.precondition_param();
    for param in [key, guard].into_iter().flatten() {
        if map.contains_key(param) {
            return Err(FillError::ModelValue {
                param: param.to_owned(),
            });
        }
    }
    let precondition = match (guard, ctx.precondition.as_ref()) {
        (Some(param), Some(sent)) => {
            let wire = precondition_value(sent).ok_or_else(|| FillError::UnknownPrecondition {
                param: param.to_owned(),
            })?;
            map.insert(param.to_owned(), wire);
            Some(sent.clone())
        }
        (None, _) | (_, None) => None,
    };
    if let Some(param) = key {
        map.insert(param.to_owned(), Value::String(ctx.effect_key()));
    }
    Ok(Filled {
        arguments,
        precondition,
    })
}

/// The wire form of `precondition`, or `None` for a kind that this binary
/// does not know.
///
/// It is the serde form of [`Precondition`]: an object with a `kind` and
/// the fields of the kind.
fn precondition_value(precondition: &Precondition) -> Option<Value> {
    match precondition {
        Precondition::Unknown => None,
        Precondition::IfMatch { .. } | Precondition::IfAbsent { .. } => {
            serde_json::to_value(precondition).ok()
        }
    }
}

/// The input `schema` of the server without the params that the harness
/// fills for the pair of `entry`.
///
/// Each filled param leaves `properties` and `required`. The server still
/// gets both params, so its own schema still holds. With no entry, the
/// schema passes unchanged.
#[must_use]
pub fn model_schema(schema: Value, entry: Option<&Entry>) -> Value {
    let mut schema = schema;
    let Some(entry) = entry else {
        return schema;
    };
    let params: Vec<&str> = [entry.key_param(), entry.precondition_param()]
        .into_iter()
        .flatten()
        .collect();
    if params.is_empty() {
        return schema;
    }
    if let Some(properties) = schema.get_mut("properties").and_then(Value::as_object_mut) {
        drop_keys(properties, &params);
    }
    if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) {
        required.retain(|name| name.as_str().is_none_or(|name| !params.contains(&name)));
    }
    schema
}

/// Remove each of `params` from `map`.
fn drop_keys(map: &mut Map<String, Value>, params: &[&str]) {
    for param in params {
        map.remove(*param);
    }
}
