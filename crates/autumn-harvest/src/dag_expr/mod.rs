//! The condition language of stored DAGs (issue #3202).
//!
//! A stored DAG cannot hold a Rust closure, so a node states its condition
//! as text: `when: "fetch.items.len() > 100"`. This module compiles that
//! text once, at upload, and evaluates it against the upstream outputs of
//! the node.
//!
//! # The language
//!
//! A condition is one [Rhai](https://rhai.rs) expression. The engine is
//! pinned to one exact Rhai release, [`ENGINE_VERSION`], and locked:
//!
//! - Only an expression compiles. A statement, a loop, a `let`, a function
//!   definition or an `import` refuses the condition.
//! - Each name is the id of one upstream node, and its value is the output
//!   of that node. The map `upstream` holds every upstream output by name,
//!   also for a name that is not a Rhai identifier. An unknown name refuses
//!   the condition at upload.
//! - The engine has the core, string, array and map functions. It has no
//!   clock, no math library, no `eval`, no `print` output and no I/O. The
//!   float power operator `**` is off, because its result can differ
//!   between platforms.
//! - Each evaluation has an operation cap, [`MAX_OPERATIONS`], and caps on
//!   depth, call levels, strings, arrays and maps.
//!
//! # Why the engine is pinned
//!
//! A condition runs inside the workflow, on each replay. If a later engine
//! gave another result for the same history, the run would take another
//! branch, and replay would break. So `Cargo.toml` pins Rhai with `=`, and
//! a change of the pin needs a new `harvest_dag` schema version. A test
//! checks the pin against [`ENGINE_VERSION`].
//!
//! # Values
//!
//! JSON maps to Rhai values. An object is a map, and an array is an array.
//! `null` is `()`, an integer is an `i64`, and a decimal is an `f64`. An
//! integer above `i64::MAX` becomes an `f64`. Rhai compares an integer with
//! a float by the float value.
//!
//! # Errors
//!
//! An evaluation error, a non-bool result or a passed cap makes the
//! condition false, so the node is skipped. A missing map field reads as
//! `()`, so `fetch.missing > 1` is an error and gives false. Test for a
//! field first with `"field" in fetch`.

use std::fmt;
use std::sync::OnceLock;

use rhai::packages::{BasicArrayPackage, BasicMapPackage, CorePackage, MoreStringPackage, Package};
use rhai::{AST, Dynamic, Engine, Map, Scope};
use serde_json::Value;

/// The Rhai release that defines the meaning of a condition.
pub const ENGINE_VERSION: &str = "1.27.0";
/// The longest condition text, in bytes.
pub const MAX_SOURCE_BYTES: usize = 4096;
/// The deepest nesting of a condition.
pub const MAX_DEPTH: usize = 32;
/// The most engine operations in one evaluation.
pub const MAX_OPERATIONS: u64 = 100_000;
/// The longest string that an evaluation can make, in bytes.
pub const MAX_STRING_BYTES: usize = 64 * 1024;
/// The most items in an array or a map that an evaluation can make.
pub const MAX_COLLECTION_ITEMS: usize = 10_000;

/// The name of the map that holds every upstream output.
pub const UPSTREAM_MAP: &str = "upstream";

/// Words that a node id cannot be a condition name for. They are Rhai
/// keywords, Rhai reserved words, or [`UPSTREAM_MAP`].
pub const RESERVED: &[&str] = &[
    "as",
    "async",
    "await",
    "break",
    "call",
    "case",
    "catch",
    "const",
    "continue",
    "curry",
    "debug",
    "default",
    "do",
    "else",
    "eval",
    "exit",
    "export",
    "false",
    "Fn",
    "fn",
    "for",
    "global",
    "go",
    "goto",
    "if",
    "import",
    "in",
    "is",
    "is_def_fn",
    "is_def_var",
    "is_shared",
    "let",
    "loop",
    "match",
    "module",
    "new",
    "nil",
    "null",
    "package",
    "print",
    "private",
    "protected",
    "public",
    "return",
    "shared",
    "spawn",
    "static",
    "super",
    "switch",
    "sync",
    "this",
    "thread",
    "throw",
    "true",
    "try",
    "type_of",
    "until",
    "upstream",
    "use",
    "var",
    "void",
    "while",
    "with",
    "yield",
];

/// True when `name` can stand as a name in a condition.
///
/// A name starts with an ASCII letter, has only ASCII letters, digits and
/// `_`, and is not in [`RESERVED`]. Another node is still in the
/// [`UPSTREAM_MAP`] map.
#[must_use]
pub fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !RESERVED.contains(&name)
}

/// A condition that did not compile or that names an unknown upstream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExprError {
    /// The byte offset in the source where the problem starts.
    pub offset: usize,
    /// What is wrong.
    pub message: String,
}

impl fmt::Display for ExprError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "at byte {}: {}", self.offset, self.message)
    }
}

impl std::error::Error for ExprError {}

/// The locked engine. All conditions share it.
fn engine() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(|| {
        let mut engine = Engine::new_raw();
        CorePackage::new().register_into_engine(&mut engine);
        MoreStringPackage::new().register_into_engine(&mut engine);
        BasicArrayPackage::new().register_into_engine(&mut engine);
        BasicMapPackage::new().register_into_engine(&mut engine);
        engine.set_module_resolver(rhai::module_resolvers::DummyModuleResolver::new());
        engine.disable_symbol("eval");
        engine.disable_symbol("**");
        engine.on_print(|_| {});
        engine.on_debug(|_, _, _| {});
        engine.set_strict_variables(true);
        // The compile scope holds placeholders. Folding would bake them in.
        engine.set_optimization_level(rhai::OptimizationLevel::None);
        engine.set_max_expr_depths(MAX_DEPTH, MAX_DEPTH);
        engine.set_max_call_levels(MAX_DEPTH);
        engine.set_max_operations(MAX_OPERATIONS);
        engine.set_max_string_size(MAX_STRING_BYTES);
        engine.set_max_array_size(MAX_COLLECTION_ITEMS);
        engine.set_max_map_size(MAX_COLLECTION_ITEMS);
        engine
    })
}

/// A compiled condition, bound to the upstream names of one node.
#[derive(Debug, Clone)]
pub struct Condition {
    source: String,
    upstreams: Vec<String>,
    ast: AST,
}

impl PartialEq for Condition {
    fn eq(&self, other: &Self) -> bool {
        self.source == other.source && self.upstreams == other.upstreams
    }
}

impl Condition {
    /// Compile `source`. Each name in it must be in `upstreams`. A name binds
    /// to its position there, which is the position of its output in
    /// [`Condition::evaluate`].
    ///
    /// # Errors
    ///
    /// Returns an [`ExprError`] for a syntax error, a statement, a limit, an
    /// unknown name, or a name that is in `upstreams` more than once.
    pub fn compile(source: &str, upstreams: &[&str]) -> Result<Self, ExprError> {
        if source.len() > MAX_SOURCE_BYTES {
            return Err(ExprError {
                offset: MAX_SOURCE_BYTES,
                message: format!("a condition is at most {MAX_SOURCE_BYTES} bytes"),
            });
        }
        for (i, name) in upstreams.iter().enumerate() {
            if upstreams[..i].contains(name) {
                return Err(ExprError {
                    offset: 0,
                    message: format!("the upstream name {name:?} is ambiguous"),
                });
            }
        }
        let mut scope = Scope::new();
        bind(&mut scope, upstreams, source, |_| None);
        let ast = engine()
            .compile_expression_with_scope(&scope, source)
            .map_err(|e| ExprError {
                offset: offset_of(source, e.position()),
                message: e.err_type().to_string(),
            })?;
        Ok(Self {
            source: source.to_string(),
            upstreams: upstreams.iter().map(|s| (*s).to_string()).collect(),
            ast,
        })
    }

    /// The text of the condition, as written.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Evaluate the condition. `outputs[i]` is the output of upstream `i`
    /// of [`Condition::compile`]. A missing output reads as `()`.
    ///
    /// An evaluation error or a result that is not a bool gives `false`.
    #[must_use]
    pub fn evaluate(&self, outputs: &[Value]) -> bool {
        self.evaluate_with(|i| outputs.get(i))
    }

    /// Evaluate the condition as [`Condition::evaluate`] does, but borrow the
    /// output of upstream `i` from `output(i)`. `None` reads as `()`.
    pub(crate) fn evaluate_with<'v>(&self, output: impl Fn(usize) -> Option<&'v Value>) -> bool {
        matches!(self.run(output), Ok(result) if result.as_bool() == Ok(true))
    }

    /// Evaluate the condition and return the value as JSON, or the error
    /// text.
    ///
    /// # Errors
    ///
    /// Returns the evaluation error as text.
    pub fn evaluate_value(&self, outputs: &[Value]) -> Result<Value, String> {
        let result = self.run(|i| outputs.get(i))?;
        rhai::serde::from_dynamic(&result).map_err(|e| e.to_string())
    }

    fn run<'v>(&self, output: impl Fn(usize) -> Option<&'v Value>) -> Result<Dynamic, String> {
        let names: Vec<&str> = self.upstreams.iter().map(String::as_str).collect();
        let mut scope = Scope::new();
        bind(&mut scope, &names, &self.source, output);
        engine()
            .eval_ast_with_scope::<Dynamic>(&mut scope, &self.ast)
            .map_err(|e| e.to_string())
    }
}

/// Push each upstream output as a constant, and the [`UPSTREAM_MAP`] map.
///
/// The copy of an output costs far more than most conditions. So a name that
/// is not in `source` gets `()` in place of its output. The language has no
/// way to read a variable whose name is not in the text, so no result
/// changes. The search is for a substring, so it can only bind too much.
///
/// The placeholder must stay. Rhai resolves a name to its place in the
/// compile scope, and `is_def_var` tests if a name is there.
fn bind<'v>(
    scope: &mut Scope<'_>,
    names: &[&str],
    source: &str,
    output: impl Fn(usize) -> Option<&'v Value>,
) {
    let reads_map = source.contains(UPSTREAM_MAP);
    let mut all = Map::new();
    for (i, name) in names.iter().enumerate() {
        let convert = || output(i).map_or(Dynamic::UNIT, to_dynamic);
        let in_map = reads_map.then(convert);
        if is_identifier(name) {
            let value = match &in_map {
                _ if !source.contains(name) => Dynamic::UNIT,
                Some(value) => value.clone(),
                None => convert(),
            };
            scope.push_constant_dynamic((*name).to_string(), value);
        }
        if let Some(value) = in_map {
            all.insert((*name).into(), value);
        }
    }
    scope.push_constant(UPSTREAM_MAP, all);
}

fn to_dynamic(value: &Value) -> Dynamic {
    rhai::serde::to_dynamic(value).unwrap_or(Dynamic::UNIT)
}

/// The byte offset of a Rhai position, which counts lines and characters
/// from 1.
fn offset_of(source: &str, position: rhai::Position) -> usize {
    let (Some(line), Some(column)) = (position.line(), position.position()) else {
        return 0;
    };
    let mut offset = 0;
    for (index, text) in source.split_inclusive('\n').enumerate() {
        if index + 1 == line {
            return offset
                + text
                    .char_indices()
                    .nth(column.saturating_sub(1))
                    .map_or(text.len(), |(at, _)| at);
        }
        offset += text.len();
    }
    source.len()
}

#[cfg(test)]
mod tests;
