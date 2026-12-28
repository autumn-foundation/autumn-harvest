//! The condition language of stored DAGs (issue #3202).
//!
//! A stored DAG cannot hold a Rust closure, so a node states its condition
//! as text: `when: "size(fetch.items) > 100"`. This module parses that text
//! once, at upload, and evaluates it against the upstream outputs of the
//! node.
//!
//! # The language
//!
//! The syntax is a subset of CEL. Each valid expression is also valid CEL,
//! with the same meaning. The subset has:
//!
//! - Literals: `null`, `true`, `false`, integers, decimals, strings in `'…'`
//!   or `"…"`, and lists `[a, b]`.
//! - Names: each name is the id of one upstream node. Its value is the
//!   output of that node.
//! - Field and index access: `a.b`, `a["b"]`, `a[0]`.
//! - Operators, from low to high precedence: `?:`, `||`, `&&`,
//!   `== != < <= > >= in`, `+ -`, `* / %`, unary `! -`.
//! - Functions: `size(x)`, `has(a.b)`, `int(x)`, `double(x)`, `string(x)`,
//!   and the methods `x.size()`, `s.contains(t)`, `s.startsWith(t)` and
//!   `s.endsWith(t)`.
//!
//! # Why Harvest owns the semantics
//!
//! A condition runs inside the workflow, on each replay. If a later engine
//! gives another result for the same history, the run takes another branch,
//! and replay breaks. So the evaluator is part of this crate and has no
//! dependency. A new meaning needs a new `harvest_dag` schema version.
//!
//! # Errors
//!
//! An evaluation error is a value. `false && error` is `false` and
//! `true || error` is `true`, as in CEL. An error that reaches the top makes
//! the condition false, so the node is skipped. Use `has(a.b)` to test for a
//! field first.
//!
//! # Limits
//!
//! The text is at most [`MAX_SOURCE_BYTES`] long, nests at most
//! [`MAX_DEPTH`] levels and has at most [`MAX_NODES`] nodes. The language has
//! no loops and no recursion, so an evaluation visits each node once.

use std::cmp::Ordering;
use std::fmt;

use serde_json::{Number, Value};

/// The longest condition text, in bytes.
pub const MAX_SOURCE_BYTES: usize = 4096;
/// The deepest nesting of a condition.
pub const MAX_DEPTH: usize = 32;
/// The most syntax nodes in a condition.
pub const MAX_NODES: usize = 512;

/// Words that a node id cannot be. They are keywords or reserved words of
/// CEL, or the names of the functions of this language.
pub const RESERVED: &[&str] = &[
    "as",
    "break",
    "const",
    "continue",
    "double",
    "else",
    "false",
    "for",
    "function",
    "has",
    "if",
    "import",
    "in",
    "int",
    "let",
    "loop",
    "namespace",
    "null",
    "package",
    "return",
    "size",
    "string",
    "true",
    "var",
    "void",
    "while",
];

/// True when `name` can stand as a name in a condition.
///
/// A name starts with an ASCII letter or `_`, has only ASCII letters, digits
/// and `_`, and is not in [`RESERVED`].
#[must_use]
pub fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !RESERVED.contains(&name)
}

/// A condition that did not parse or that names an unknown upstream.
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

fn err<T>(offset: usize, message: impl Into<String>) -> Result<T, ExprError> {
    Err(ExprError {
        offset,
        message: message.into(),
    })
}

/// A parsed condition, bound to the upstream names of one node.
#[derive(Debug, Clone, PartialEq)]
pub struct Condition {
    source: String,
    root: Node,
}

impl Condition {
    /// Parse `source`. Each name in it must be in `upstreams`. A name binds
    /// to its position there, which is the position of its output in
    /// [`Condition::evaluate`].
    ///
    /// # Errors
    ///
    /// Returns an [`ExprError`] for a syntax error, a limit, an unknown name,
    /// or a name that is in `upstreams` more than once.
    pub fn compile(source: &str, upstreams: &[&str]) -> Result<Self, ExprError> {
        if source.len() > MAX_SOURCE_BYTES {
            return err(
                MAX_SOURCE_BYTES,
                format!("a condition is at most {MAX_SOURCE_BYTES} bytes"),
            );
        }
        let tokens = lex(source)?;
        let mut parser = Parser {
            tokens: &tokens,
            pos: 0,
            depth: 0,
            nodes: 0,
            upstreams,
            end: source.len(),
        };
        let root = parser.expr()?;
        if let Some(token) = parser.peek() {
            return err(token.offset, "unexpected text after the condition");
        }
        Ok(Self {
            source: source.to_string(),
            root,
        })
    }

    /// The text of the condition, as written.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Evaluate the condition. `outputs[i]` is the output of upstream `i`
    /// of [`Condition::compile`]. A missing output reads as `null`.
    ///
    /// An evaluation error gives `false`.
    #[must_use]
    pub fn evaluate(&self, outputs: &[Value]) -> bool {
        matches!(eval(&self.root, outputs), Ok(Value::Bool(true)))
    }

    /// Evaluate the condition and return the value or the error text.
    ///
    /// # Errors
    ///
    /// Returns the evaluation error as text.
    pub fn evaluate_value(&self, outputs: &[Value]) -> Result<Value, String> {
        eval(&self.root, outputs).map_err(|e| e.0)
    }
}

// ── Lexer ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Int(i64),
    Double(f64),
    Str(String),
    Ident(String),
    Punct(&'static str),
}

#[derive(Debug, Clone, PartialEq)]
struct Token {
    tok: Tok,
    offset: usize,
}

/// The operators and marks, longest first, so `<=` wins over `<`.
const PUNCT: &[&str] = &[
    "==", "!=", "<=", ">=", "&&", "||", "<", ">", "+", "-", "*", "/", "%", "!", "(", ")", "[", "]",
    ".", ",", "?", ":",
];

fn lex(source: &str) -> Result<Vec<Token>, ExprError> {
    let bytes = source.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
        } else if b.is_ascii_digit() {
            let (tok, next) = lex_number(source, i)?;
            tokens.push(Token { tok, offset: i });
            i = next;
        } else if b == b'\'' || b == b'"' {
            let (text, next) = lex_string(source, i)?;
            tokens.push(Token {
                tok: Tok::Str(text),
                offset: i,
            });
            i = next;
        } else if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(Token {
                tok: Tok::Ident(source[start..i].to_string()),
                offset: start,
            });
        } else if let Some(p) = PUNCT.iter().find(|p| source[i..].starts_with(*p)).copied() {
            tokens.push(Token {
                tok: Tok::Punct(p),
                offset: i,
            });
            i += p.len();
        } else {
            let c = source[i..].chars().next().unwrap_or('?');
            return err(i, format!("unexpected character {c:?}"));
        }
    }
    Ok(tokens)
}

fn lex_number(source: &str, start: usize) -> Result<(Tok, usize), ExprError> {
    let bytes = source.as_bytes();
    let mut i = start;
    let digits = |i: &mut usize| {
        while *i < bytes.len() && bytes[*i].is_ascii_digit() {
            *i += 1;
        }
    };
    digits(&mut i);
    let mut is_double = false;
    if i + 1 < bytes.len() && bytes[i] == b'.' && bytes[i + 1].is_ascii_digit() {
        is_double = true;
        i += 1;
        digits(&mut i);
    }
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        let mut j = i + 1;
        if j < bytes.len() && (bytes[j] == b'+' || bytes[j] == b'-') {
            j += 1;
        }
        if j < bytes.len() && bytes[j].is_ascii_digit() {
            is_double = true;
            i = j;
            digits(&mut i);
        }
    }
    if i < bytes.len() && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
        return err(i, "a number cannot run into a name");
    }
    let text = &source[start..i];
    if is_double {
        match text.parse::<f64>() {
            Ok(d) if d.is_finite() => Ok((Tok::Double(d), i)),
            _ => err(start, format!("the number {text} is out of range")),
        }
    } else {
        text.parse::<i64>().map_or_else(
            |_| err(start, format!("the integer {text} is out of range")),
            |n| Ok((Tok::Int(n), i)),
        )
    }
}

fn lex_string(source: &str, start: usize) -> Result<(String, usize), ExprError> {
    let quote = source.as_bytes()[start] as char;
    let mut out = String::new();
    let mut chars = source[start + 1..].char_indices();
    while let Some((rel, c)) = chars.next() {
        let at = start + 1 + rel;
        match c {
            c if c == quote => return Ok((out, at + 1)),
            '\n' | '\r' => return err(at, "a string cannot hold a line break"),
            '\\' => {
                let Some((_, e)) = chars.next() else {
                    break;
                };
                match e {
                    '\\' => out.push('\\'),
                    '"' => out.push('"'),
                    '\'' => out.push('\''),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    'u' => {
                        let mut code = 0u32;
                        for _ in 0..4 {
                            let digit = chars.next().and_then(|(_, h)| h.to_digit(16)).ok_or_else(
                                || ExprError {
                                    offset: at,
                                    message: "\\u needs four hex digits".to_string(),
                                },
                            )?;
                            code = code * 16 + digit;
                        }
                        let Some(ch) = char::from_u32(code) else {
                            return err(at, "\\u names no character");
                        };
                        out.push(ch);
                    }
                    other => return err(at, format!("unknown escape \\{other}")),
                }
            }
            c => out.push(c),
        }
    }
    err(start, "a string has no closing quote")
}

// ── Syntax tree and parser ──────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BinOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Func {
    Size,
    Int,
    Double,
    String,
    Contains,
    StartsWith,
    EndsWith,
}

#[derive(Debug, Clone, PartialEq)]
enum Node {
    Lit(Value),
    Upstream(usize),
    List(Vec<Self>),
    Field(Box<Self>, String),
    Index(Box<Self>, Box<Self>),
    Has(Box<Self>, String),
    Not(Box<Self>),
    Neg(Box<Self>),
    Bin(BinOp, Box<Self>, Box<Self>),
    Cond(Box<Self>, Box<Self>, Box<Self>),
    Call(Func, Vec<Self>),
}

struct Parser<'a> {
    tokens: &'a [Token],
    pos: usize,
    depth: usize,
    nodes: usize,
    upstreams: &'a [&'a str],
    end: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn offset(&self) -> usize {
        self.peek().map_or(self.end, |t| t.offset)
    }

    fn eat(&mut self, p: &str) -> bool {
        if matches!(self.peek(), Some(Token { tok: Tok::Punct(q), .. }) if *q == p) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, p: &str) -> Result<(), ExprError> {
        if self.eat(p) {
            Ok(())
        } else {
            err(self.offset(), format!("expected `{p}`"))
        }
    }

    fn node(&mut self, node: Node) -> Result<Node, ExprError> {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return err(
                self.offset(),
                format!("a condition has at most {MAX_NODES} nodes"),
            );
        }
        Ok(node)
    }

    fn enter(&mut self) -> Result<(), ExprError> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return err(
                self.offset(),
                format!("a condition nests at most {MAX_DEPTH} levels"),
            );
        }
        Ok(())
    }

    fn expr(&mut self) -> Result<Node, ExprError> {
        self.enter()?;
        let test = self.or()?;
        let out = if self.eat("?") {
            let then = self.expr()?;
            self.expect(":")?;
            let other = self.expr()?;
            self.node(Node::Cond(Box::new(test), Box::new(then), Box::new(other)))?
        } else {
            test
        };
        self.depth -= 1;
        Ok(out)
    }

    fn binary(
        &mut self,
        ops: &[(&str, BinOp)],
        next: fn(&mut Self) -> Result<Node, ExprError>,
    ) -> Result<Node, ExprError> {
        let mut left = next(self)?;
        'outer: loop {
            for (text, op) in ops {
                if self.eat(text) {
                    let right = next(self)?;
                    left = self.node(Node::Bin(*op, Box::new(left), Box::new(right)))?;
                    continue 'outer;
                }
            }
            return Ok(left);
        }
    }

    fn or(&mut self) -> Result<Node, ExprError> {
        self.binary(&[("||", BinOp::Or)], Self::and)
    }

    fn and(&mut self) -> Result<Node, ExprError> {
        self.binary(&[("&&", BinOp::And)], Self::relation)
    }

    fn relation(&mut self) -> Result<Node, ExprError> {
        let mut left = self.additive()?;
        loop {
            let op = match self.peek() {
                Some(Token {
                    tok: Tok::Punct(p), ..
                }) => match *p {
                    "==" => BinOp::Eq,
                    "!=" => BinOp::Ne,
                    "<" => BinOp::Lt,
                    "<=" => BinOp::Le,
                    ">" => BinOp::Gt,
                    ">=" => BinOp::Ge,
                    _ => return Ok(left),
                },
                Some(Token {
                    tok: Tok::Ident(w), ..
                }) if w == "in" => BinOp::In,
                _ => return Ok(left),
            };
            self.pos += 1;
            let right = self.additive()?;
            left = self.node(Node::Bin(op, Box::new(left), Box::new(right)))?;
        }
    }

    fn additive(&mut self) -> Result<Node, ExprError> {
        self.binary(
            &[("+", BinOp::Add), ("-", BinOp::Sub)],
            Self::multiplicative,
        )
    }

    fn multiplicative(&mut self) -> Result<Node, ExprError> {
        self.binary(
            &[("*", BinOp::Mul), ("/", BinOp::Div), ("%", BinOp::Rem)],
            Self::unary,
        )
    }

    fn unary(&mut self) -> Result<Node, ExprError> {
        if self.eat("!") {
            self.enter()?;
            let inner = self.unary()?;
            self.depth -= 1;
            return self.node(Node::Not(Box::new(inner)));
        }
        if self.eat("-") {
            // A minus before a number literal folds into the literal.
            let folded = match self.peek().map(|t| &t.tok) {
                Some(Tok::Int(n)) => Some(Value::from(-*n)),
                Some(Tok::Double(d)) => Number::from_f64(-*d).map(Value::Number),
                _ => None,
            };
            if let Some(value) = folded {
                self.pos += 1;
                let lit = self.node(Node::Lit(value))?;
                return self.postfix(lit);
            }
            self.enter()?;
            let inner = self.unary()?;
            self.depth -= 1;
            return self.node(Node::Neg(Box::new(inner)));
        }
        let primary = self.primary()?;
        self.postfix(primary)
    }

    fn postfix(&mut self, mut node: Node) -> Result<Node, ExprError> {
        loop {
            if self.eat(".") {
                let at = self.offset();
                let Some(Token {
                    tok: Tok::Ident(name),
                    ..
                }) = self.peek().cloned()
                else {
                    return err(at, "expected a field name after `.`");
                };
                self.pos += 1;
                if self.eat("(") {
                    let func = match name.as_str() {
                        "size" => Func::Size,
                        "contains" => Func::Contains,
                        "startsWith" => Func::StartsWith,
                        "endsWith" => Func::EndsWith,
                        other => return err(at, format!("unknown method `{other}`")),
                    };
                    let mut args = vec![node];
                    args.extend(self.args()?);
                    let want = if func == Func::Size { 1 } else { 2 };
                    if args.len() != want {
                        return err(at, format!("`{name}` takes {} argument(s)", want - 1));
                    }
                    node = self.node(Node::Call(func, args))?;
                } else {
                    node = self.node(Node::Field(Box::new(node), name))?;
                }
            } else if self.eat("[") {
                let index = self.expr()?;
                self.expect("]")?;
                node = self.node(Node::Index(Box::new(node), Box::new(index)))?;
            } else {
                return Ok(node);
            }
        }
    }

    fn args(&mut self) -> Result<Vec<Node>, ExprError> {
        let mut args = Vec::new();
        if self.eat(")") {
            return Ok(args);
        }
        loop {
            args.push(self.expr()?);
            if self.eat(")") {
                return Ok(args);
            }
            self.expect(",")?;
        }
    }

    fn primary(&mut self) -> Result<Node, ExprError> {
        let at = self.offset();
        let Some(token) = self.peek().cloned() else {
            return err(at, "the condition ends too early");
        };
        self.pos += 1;
        match token.tok {
            Tok::Int(n) => self.node(Node::Lit(Value::from(n))),
            Tok::Double(d) => {
                let value = number(d).map_err(|e| ExprError {
                    offset: at,
                    message: e.0,
                })?;
                self.node(Node::Lit(value))
            }
            Tok::Str(s) => self.node(Node::Lit(Value::String(s))),
            Tok::Punct("(") => {
                let inner = self.expr()?;
                self.expect(")")?;
                Ok(inner)
            }
            Tok::Punct("[") => {
                self.enter()?;
                let mut items = Vec::new();
                if !self.eat("]") {
                    loop {
                        items.push(self.expr()?);
                        if self.eat("]") {
                            break;
                        }
                        self.expect(",")?;
                    }
                }
                self.depth -= 1;
                self.node(Node::List(items))
            }
            Tok::Ident(name) => self.name(&name, at),
            Tok::Punct(p) => err(at, format!("unexpected `{p}`")),
        }
    }

    fn name(&mut self, name: &str, at: usize) -> Result<Node, ExprError> {
        match name {
            "true" => self.node(Node::Lit(Value::Bool(true))),
            "false" => self.node(Node::Lit(Value::Bool(false))),
            "null" => self.node(Node::Lit(Value::Null)),
            "has" => {
                self.expect("(")?;
                let arg = self.expr()?;
                self.expect(")")?;
                let Node::Field(object, field) = arg else {
                    return err(at, "`has` takes a field access, such as `has(a.b)`");
                };
                self.node(Node::Has(object, field))
            }
            "size" | "int" | "double" | "string" => {
                let func = match name {
                    "size" => Func::Size,
                    "int" => Func::Int,
                    "double" => Func::Double,
                    _ => Func::String,
                };
                self.expect("(")?;
                let args = self.args()?;
                if args.len() != 1 {
                    return err(at, format!("`{name}` takes one argument"));
                }
                self.node(Node::Call(func, args))
            }
            _ if RESERVED.contains(&name) => err(at, format!("`{name}` is a reserved word")),
            _ => {
                let mut found = self
                    .upstreams
                    .iter()
                    .enumerate()
                    .filter(|(_, u)| **u == name);
                let Some((index, _)) = found.next() else {
                    return err(
                        at,
                        format!(
                            "`{name}` is not an upstream of this node; the upstreams are [{}]",
                            self.upstreams.join(", ")
                        ),
                    );
                };
                if found.next().is_some() {
                    return err(at, format!("two upstreams are named `{name}`"));
                }
                self.node(Node::Upstream(index))
            }
        }
    }
}

// ── Evaluation ──────────────────────────────────────────────────────────────

/// An evaluation error. It is a value until it reaches the top.
#[derive(Debug, Clone, PartialEq, Eq)]
struct EvalError(String);

type Eval = Result<Value, EvalError>;

fn fail(message: impl Into<String>) -> Eval {
    Err(EvalError(message.into()))
}

/// A finite `f64` as a JSON number.
fn number(d: f64) -> Eval {
    Number::from_f64(d).map_or_else(
        || fail("the result is not a finite number"),
        |n| Ok(Value::Number(n)),
    )
}

/// A number in the form that arithmetic uses.
#[derive(Debug, Clone, Copy)]
enum Num {
    Int(i64),
    Double(f64),
}

/// The number in `value`. An integer above `i64::MAX` has no exact form in
/// arithmetic, so it gives `None`, and the call fails.
fn as_num(value: &Value) -> Option<Num> {
    let Value::Number(n) = value else {
        return None;
    };
    if let Some(i) = n.as_i64() {
        return Some(Num::Int(i));
    }
    if n.is_u64() {
        return None;
    }
    n.as_f64().map(Num::Double)
}

/// A number in the exact form that a comparison uses.
#[derive(Debug, Clone, Copy)]
enum Exact {
    Int(i128),
    Double(f64),
}

fn as_exact(value: &Value) -> Option<Exact> {
    let Value::Number(n) = value else {
        return None;
    };
    if let Some(i) = n.as_i64() {
        return Some(Exact::Int(i128::from(i)));
    }
    if let Some(u) = n.as_u64() {
        return Some(Exact::Int(i128::from(u)));
    }
    n.as_f64().map(Exact::Double)
}

/// Compare an integer with a double without a rounding of the integer.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    reason = "the bounds check keeps the truncated value inside i128"
)]
fn compare_int_double(i: i128, d: f64) -> Option<Ordering> {
    if d.is_nan() {
        return None;
    }
    // 2^120 is far above each JSON integer and inside the i128 range.
    let bound = 2f64.powi(120);
    if d >= bound {
        return Some(Ordering::Less);
    }
    if d <= -bound {
        return Some(Ordering::Greater);
    }
    let whole = d.trunc();
    match i.cmp(&(whole as i128)) {
        Ordering::Equal => (whole - d).partial_cmp(&0.0),
        order => Some(order),
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "CEL compares an int and a double by their numeric values"
)]
const fn to_f64(n: Num) -> f64 {
    match n {
        Num::Int(i) => i as f64,
        Num::Double(d) => d,
    }
}

const fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "list",
        Value::Object(_) => "map",
    }
}

fn eval(node: &Node, outputs: &[Value]) -> Eval {
    match node {
        Node::Lit(v) => Ok(v.clone()),
        Node::Upstream(i) => Ok(outputs.get(*i).cloned().unwrap_or(Value::Null)),
        Node::List(items) => items
            .iter()
            .map(|item| eval(item, outputs))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Node::Field(object, field) => match eval(object, outputs)? {
            Value::Object(map) => map
                .get(field)
                .cloned()
                .map_or_else(|| fail(format!("no field `{field}`")), Ok),
            other => fail(format!(
                "cannot read field `{field}` of a {}",
                type_name(&other)
            )),
        },
        Node::Has(object, field) => match eval(object, outputs)? {
            Value::Object(map) => Ok(Value::Bool(map.contains_key(field))),
            other => fail(format!("`has` needs a map, not a {}", type_name(&other))),
        },
        Node::Index(object, index) => index_value(eval(object, outputs)?, &eval(index, outputs)?),
        Node::Not(inner) => match eval(inner, outputs)? {
            Value::Bool(b) => Ok(Value::Bool(!b)),
            other => fail(format!("`!` needs a bool, not a {}", type_name(&other))),
        },
        Node::Neg(inner) => {
            let value = eval(inner, outputs)?;
            match as_num(&value) {
                Some(Num::Int(i)) => i
                    .checked_neg()
                    .map_or_else(|| fail("integer overflow"), |n| Ok(Value::from(n))),
                Some(Num::Double(d)) => number(-d),
                None => fail(format!("`-` needs a number, not a {}", type_name(&value))),
            }
        }
        Node::Cond(test, then, other) => match eval(test, outputs)? {
            Value::Bool(true) => eval(then, outputs),
            Value::Bool(false) => eval(other, outputs),
            v => fail(format!("`?:` needs a bool, not a {}", type_name(&v))),
        },
        Node::Bin(BinOp::And, left, right) => logic(left, right, outputs, false),
        Node::Bin(BinOp::Or, left, right) => logic(left, right, outputs, true),
        Node::Bin(op, left, right) => binary(*op, &eval(left, outputs)?, &eval(right, outputs)?),
        Node::Call(func, args) => {
            let values = args
                .iter()
                .map(|arg| eval(arg, outputs))
                .collect::<Result<Vec<_>, _>>()?;
            call(*func, &values)
        }
    }
}

/// `&&` (`short` is false) and `||` (`short` is true). The CEL error rules
/// apply: a deciding value on one side wins over an error on the other.
fn logic(left: &Node, right: &Node, outputs: &[Value], short: bool) -> Eval {
    let as_bool = |value: Eval| match value {
        Ok(Value::Bool(b)) => Ok(b),
        Ok(other) => Err(EvalError(format!(
            "`&&` and `||` need bools, not a {}",
            type_name(&other)
        ))),
        Err(e) => Err(e),
    };
    let l = as_bool(eval(left, outputs));
    if l == Ok(short) {
        return Ok(Value::Bool(short));
    }
    let r = as_bool(eval(right, outputs));
    match (l, r) {
        (_, Ok(b)) if b == short => Ok(Value::Bool(short)),
        (Ok(_), Ok(_)) => Ok(Value::Bool(!short)),
        (Err(e), _) | (_, Err(e)) => Err(e),
    }
}

fn index_value(object: Value, index: &Value) -> Eval {
    match (object, index) {
        (Value::Array(items), index) => {
            let Some(Num::Int(i)) = as_num(index) else {
                return fail("a list index is an integer");
            };
            usize::try_from(i)
                .ok()
                .and_then(|i| items.into_iter().nth(i))
                .map_or_else(|| fail(format!("index {i} is out of range")), Ok)
        }
        (Value::Object(mut map), Value::String(key)) => map
            .remove(key)
            .map_or_else(|| fail(format!("no key {key:?}")), Ok),
        (Value::Object(_), other) => {
            fail(format!("a map key is a string, not a {}", type_name(other)))
        }
        (other, _) => fail(format!("cannot index a {}", type_name(&other))),
    }
}

/// Deep equality. Numbers compare by value, so `1 == 1.0`.
fn equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(_), Value::Number(_)) => {
            compare_numbers(as_exact(a), as_exact(b)) == Some(Ordering::Equal)
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| equal(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| equal(v, w)))
        }
        _ => a == b,
    }
}

fn compare_numbers(a: Option<Exact>, b: Option<Exact>) -> Option<Ordering> {
    match (a?, b?) {
        (Exact::Int(x), Exact::Int(y)) => Some(x.cmp(&y)),
        (Exact::Int(x), Exact::Double(y)) => compare_int_double(x, y),
        (Exact::Double(x), Exact::Int(y)) => compare_int_double(y, x).map(Ordering::reverse),
        (Exact::Double(x), Exact::Double(y)) => x.partial_cmp(&y),
    }
}

fn binary(op: BinOp, a: &Value, b: &Value) -> Eval {
    match op {
        BinOp::Eq => Ok(Value::Bool(equal(a, b))),
        BinOp::Ne => Ok(Value::Bool(!equal(a, b))),
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
            let order = match (a, b) {
                (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
                (Value::Number(_), Value::Number(_)) => compare_numbers(as_exact(a), as_exact(b)),
                _ => {
                    return fail(format!(
                        "cannot order a {} and a {}",
                        type_name(a),
                        type_name(b)
                    ));
                }
            };
            let Some(order) = order else {
                return fail("cannot order these numbers");
            };
            Ok(Value::Bool(match op {
                BinOp::Lt => order == Ordering::Less,
                BinOp::Le => order != Ordering::Greater,
                BinOp::Gt => order == Ordering::Greater,
                _ => order != Ordering::Less,
            }))
        }
        BinOp::In => match b {
            Value::Array(items) => Ok(Value::Bool(items.iter().any(|item| equal(a, item)))),
            Value::Object(map) => match a {
                Value::String(key) => Ok(Value::Bool(map.contains_key(key))),
                other => fail(format!("a map key is a string, not a {}", type_name(other))),
            },
            other => fail(format!(
                "`in` needs a list or a map, not a {}",
                type_name(other)
            )),
        },
        BinOp::Add => match (a, b) {
            (Value::String(x), Value::String(y)) => Ok(Value::String(format!("{x}{y}"))),
            (Value::Array(x), Value::Array(y)) => {
                Ok(Value::Array(x.iter().chain(y).cloned().collect()))
            }
            _ => arithmetic(op, a, b),
        },
        _ => arithmetic(op, a, b),
    }
}

fn arithmetic(op: BinOp, a: &Value, b: &Value) -> Eval {
    let (Some(x), Some(y)) = (as_num(a), as_num(b)) else {
        return fail(format!(
            "cannot apply an arithmetic operator to a {} and a {}",
            type_name(a),
            type_name(b)
        ));
    };
    if let (Num::Int(x), Num::Int(y)) = (x, y) {
        let result = match op {
            BinOp::Add => x.checked_add(y),
            BinOp::Sub => x.checked_sub(y),
            BinOp::Mul => x.checked_mul(y),
            BinOp::Div if y == 0 => return fail("division by zero"),
            BinOp::Div => x.checked_div(y),
            BinOp::Rem if y == 0 => return fail("modulus by zero"),
            BinOp::Rem => x.checked_rem(y),
            _ => None,
        };
        return result.map_or_else(|| fail("integer overflow"), |n| Ok(Value::from(n)));
    }
    let (x, y) = (to_f64(x), to_f64(y));
    match op {
        BinOp::Add => number(x + y),
        BinOp::Sub => number(x - y),
        BinOp::Mul => number(x * y),
        BinOp::Div => number(x / y),
        _ => fail("`%` needs integers"),
    }
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "`int(x)` truncates toward zero, after a range check"
)]
fn call(func: Func, args: &[Value]) -> Eval {
    let arg = args.first().unwrap_or(&Value::Null);
    match func {
        Func::Size => match arg {
            Value::String(s) => Ok(Value::from(s.chars().count())),
            Value::Array(items) => Ok(Value::from(items.len())),
            Value::Object(map) => Ok(Value::from(map.len())),
            other => fail(format!(
                "`size` needs a string, list or map, not a {}",
                type_name(other)
            )),
        },
        Func::Int => match (arg, as_num(arg)) {
            (_, Some(Num::Int(i))) => Ok(Value::from(i)),
            // The bounds are the nearest `f64` values inside the `i64` range.
            (_, Some(Num::Double(d)))
                if d.is_finite()
                    && d > -9.223_372_036_854_776e18
                    && d < 9.223_372_036_854_776e18 =>
            {
                Ok(Value::from(d.trunc() as i64))
            }
            (Value::String(s), _) => s.parse::<i64>().map_or_else(
                |_| fail(format!("{s:?} is not an integer")),
                |i| Ok(Value::from(i)),
            ),
            _ => fail(format!("`int` cannot convert a {}", type_name(arg))),
        },
        Func::Double => match (arg, as_num(arg)) {
            (_, Some(n)) => number(to_f64(n)),
            (Value::String(s), _) => s
                .parse::<f64>()
                .map_or_else(|_| fail(format!("{s:?} is not a number")), number),
            _ => fail(format!("`double` cannot convert a {}", type_name(arg))),
        },
        Func::String => match arg {
            Value::String(s) => Ok(Value::String(s.clone())),
            Value::Bool(_) | Value::Number(_) => Ok(Value::String(arg.to_string())),
            other => fail(format!("`string` cannot convert a {}", type_name(other))),
        },
        Func::Contains | Func::StartsWith | Func::EndsWith => {
            let (Value::String(s), Some(Value::String(t))) = (arg, args.get(1)) else {
                return fail("this method needs two strings");
            };
            Ok(Value::Bool(match func {
                Func::Contains => s.contains(t.as_str()),
                Func::StartsWith => s.starts_with(t.as_str()),
                _ => s.ends_with(t.as_str()),
            }))
        }
    }
}

#[cfg(test)]
mod tests;
