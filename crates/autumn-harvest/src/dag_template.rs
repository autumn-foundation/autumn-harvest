//! Static input templates for DAG nodes (issue #3235).
//!
//! A template is a JSON value. Each string in it can hold `{{ path }}`
//! references. A path starts with `input` (the DAG input) or with the name of
//! an upstream node (its output). Each next segment is an object key or an
//! array index: `{{ list_stale.items.0.id }}`.
//!
//! A string that is one reference and nothing else takes the referenced
//! value with its JSON type. A string with other text takes the text form of
//! each value: a string stays as it is, `null` and a missing value give an
//! empty text, and any other value gives its JSON text.
//!
//! A template has no functions, filters or loops. It cannot run code, so a
//! render is pure and gives the same value on each replay.

use std::collections::BTreeSet;
use std::fmt;

use serde_json::Value;

/// The root name of a path that reads the DAG input.
pub const INPUT_ROOT: &str = "input";

/// The most references in one template.
pub const MAX_REFERENCES: usize = 256;

/// The most segments in one path.
pub const MAX_PATH_SEGMENTS: usize = 32;

/// Why a template does not parse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplateError {
    /// A `{{` has no `}}` after it.
    Unclosed {
        /// The string that holds the reference.
        text: String,
    },
    /// A path is empty or has an empty segment.
    BadPath {
        /// The path as written.
        path: String,
    },
    /// The template holds more than [`MAX_REFERENCES`] references.
    TooManyReferences,
}

impl fmt::Display for TemplateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unclosed { text } => write!(f, "`{{{{` has no `}}}}` in {text:?}"),
            Self::BadPath { path } => write!(
                f,
                "bad path {path:?}: write `input` or a node name, then `.key` or `.0` segments, \
                 with at most {MAX_PATH_SEGMENTS} segments"
            ),
            Self::TooManyReferences => {
                write!(f, "a template holds at most {MAX_REFERENCES} references")
            }
        }
    }
}

impl std::error::Error for TemplateError {}

/// One part of a template string.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Text(String),
    Path(Vec<String>),
}

/// A template value, with each string split into text and paths.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Node {
    Literal(Value),
    Text(Vec<Part>),
    Array(Vec<Self>),
    Object(Vec<(String, Self)>),
}

/// A parsed template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Template {
    source: Value,
    root: Node,
}

impl Template {
    /// Parse a template value.
    ///
    /// # Errors
    ///
    /// Returns a [`TemplateError`] for an unclosed reference, a bad path, or
    /// too many references.
    pub fn parse(source: &Value) -> Result<Self, TemplateError> {
        let mut count = 0;
        let root = parse_node(source, &mut count)?;
        Ok(Self {
            source: source.clone(),
            root,
        })
    }

    /// The template value as written.
    #[must_use]
    pub const fn source(&self) -> &Value {
        &self.source
    }

    /// The root name of each path, other than [`INPUT_ROOT`], in name order.
    #[must_use]
    pub fn node_names(&self) -> BTreeSet<&str> {
        let mut names = BTreeSet::new();
        collect_names(&self.root, &mut names);
        names
    }

    /// Render the template. `input` is the DAG input. `output` gives the
    /// output of a node by name, or `None` for an unknown name.
    #[must_use]
    pub fn render<'a>(
        &self,
        input: &'a Value,
        output: impl Fn(&str) -> Option<&'a Value>,
    ) -> Value {
        render_node(&self.root, &|root: &str| {
            if root == INPUT_ROOT {
                Some(input)
            } else {
                output(root)
            }
        })
    }
}

fn parse_node(value: &Value, count: &mut usize) -> Result<Node, TemplateError> {
    Ok(match value {
        Value::String(text) if text.contains("{{") => Node::Text(parse_text(text, count)?),
        Value::Array(items) => Node::Array(
            items
                .iter()
                .map(|item| parse_node(item, count))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(map) => Node::Object(
            map.iter()
                .map(|(key, item)| Ok((key.clone(), parse_node(item, count)?)))
                .collect::<Result<_, TemplateError>>()?,
        ),
        other => Node::Literal(other.clone()),
    })
}

fn parse_text(text: &str, count: &mut usize) -> Result<Vec<Part>, TemplateError> {
    let mut parts = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find("{{") {
        if start > 0 {
            parts.push(Part::Text(rest[..start].to_owned()));
        }
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else {
            return Err(TemplateError::Unclosed {
                text: text.to_owned(),
            });
        };
        parts.push(Part::Path(parse_path(after[..end].trim())?));
        *count += 1;
        if *count > MAX_REFERENCES {
            return Err(TemplateError::TooManyReferences);
        }
        rest = &after[end + 2..];
    }
    if !rest.is_empty() {
        parts.push(Part::Text(rest.to_owned()));
    }
    Ok(parts)
}

fn parse_path(path: &str) -> Result<Vec<String>, TemplateError> {
    let segments: Vec<String> = path.split('.').map(str::to_owned).collect();
    let bad = segments.len() > MAX_PATH_SEGMENTS
        || segments
            .iter()
            .any(|s| s.is_empty() || s.chars().any(|c| c.is_whitespace() || c == '{'));
    if bad {
        return Err(TemplateError::BadPath {
            path: path.to_owned(),
        });
    }
    Ok(segments)
}

fn collect_names<'a>(node: &'a Node, names: &mut BTreeSet<&'a str>) {
    match node {
        Node::Literal(_) => {}
        Node::Text(parts) => {
            for part in parts {
                if let Part::Path(path) = part
                    && let Some(root) = path.first()
                    && root != INPUT_ROOT
                {
                    names.insert(root);
                }
            }
        }
        Node::Array(items) => items.iter().for_each(|item| collect_names(item, names)),
        Node::Object(entries) => entries
            .iter()
            .for_each(|(_, item)| collect_names(item, names)),
    }
}

fn render_node<'a>(node: &Node, lookup: &dyn Fn(&str) -> Option<&'a Value>) -> Value {
    match node {
        Node::Literal(value) => value.clone(),
        Node::Text(parts) => {
            if let [Part::Path(path)] = parts.as_slice() {
                return resolve(path, lookup).cloned().unwrap_or(Value::Null);
            }
            let mut out = String::new();
            for part in parts {
                match part {
                    Part::Text(text) => out.push_str(text),
                    Part::Path(path) => match resolve(path, lookup) {
                        None | Some(Value::Null) => {}
                        Some(Value::String(text)) => out.push_str(text),
                        Some(other) => out.push_str(&other.to_string()),
                    },
                }
            }
            Value::String(out)
        }
        Node::Array(items) => Value::Array(items.iter().map(|i| render_node(i, lookup)).collect()),
        Node::Object(entries) => Value::Object(
            entries
                .iter()
                .map(|(key, item)| (key.clone(), render_node(item, lookup)))
                .collect(),
        ),
    }
}

fn resolve<'a>(path: &[String], lookup: &dyn Fn(&str) -> Option<&'a Value>) -> Option<&'a Value> {
    let (root, rest) = path.split_first()?;
    rest.iter()
        .try_fold(lookup(root)?, |value, segment| match value {
            Value::Object(map) => map.get(segment),
            Value::Array(items) => segment.parse::<usize>().ok().and_then(|i| items.get(i)),
            _ => None,
        })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn render(template: &Value, input: &Value, outputs: &[(&str, Value)]) -> Value {
        let template = Template::parse(template).unwrap();
        template.render(input, |name| {
            outputs.iter().find(|(n, _)| *n == name).map(|(_, v)| v)
        })
    }

    #[test]
    fn a_whole_reference_keeps_the_json_type() {
        let outputs = [("list", json!({"items": [{"id": 7}, {"id": 9}]}))];
        let template = json!({
            "ids": "{{ list.items }}",
            "first": "{{list.items.0.id}}",
            "region": "{{ input.region }}",
            "fixed": 3,
            "nested": ["{{ list.items.1 }}", true, null]
        });
        assert_eq!(
            render(&template, &json!({"region": "eu"}), &outputs),
            json!({
                "ids": [{"id": 7}, {"id": 9}],
                "first": 7,
                "region": "eu",
                "fixed": 3,
                "nested": [{"id": 9}, true, null]
            })
        );
    }

    #[test]
    fn text_with_references_takes_the_text_form() {
        let outputs = [("q", json!({"n": 2, "s": "x", "o": {"a": 1}, "z": null}))];
        let template = json!("n={{ q.n }} s={{ q.s }} o={{ q.o }} z={{ q.z }} m={{ q.missing }}.");
        assert_eq!(
            render(&template, &json!({}), &outputs),
            json!("n=2 s=x o={\"a\":1} z= m=.")
        );
    }

    #[test]
    fn a_missing_value_is_null() {
        let outputs = [("a", json!([1]))];
        assert_eq!(
            render(&json!("{{ a.5 }}"), &json!({}), &outputs),
            Value::Null
        );
        assert_eq!(
            render(&json!("{{ a.x }}"), &json!({}), &outputs),
            Value::Null
        );
        assert_eq!(
            render(&json!("{{ nope }}"), &json!({}), &outputs),
            Value::Null
        );
        assert_eq!(
            render(&json!("{{ input.x.y }}"), &json!(1), &outputs),
            Value::Null
        );
    }

    #[test]
    fn plain_strings_and_keys_are_not_templates() {
        let template = json!({"{{ key }}": "a } b { c", "s": "}}"});
        assert_eq!(render(&template, &json!({}), &[]), template);
    }

    #[test]
    fn node_names_skip_the_input() {
        let template = Template::parse(&json!({
            "a": "{{ b.x }} {{ input.y }}",
            "c": ["{{ a }}", "{{ b }}"]
        }))
        .unwrap();
        assert_eq!(
            template.node_names().into_iter().collect::<Vec<_>>(),
            ["a", "b"]
        );
    }

    #[test]
    fn bad_templates_are_refused() {
        let parse = |v: Value| Template::parse(&v).unwrap_err();
        assert!(matches!(
            parse(json!("{{ a.b")),
            TemplateError::Unclosed { .. }
        ));
        for path in ["{{ }}", "{{ a..b }}", "{{ .a }}", "{{ a b }}", "{{ a.{b }}"] {
            assert!(
                matches!(parse(json!(path)), TemplateError::BadPath { .. }),
                "{path}"
            );
        }
        let deep = format!("{{{{ {} }}}}", vec!["a"; MAX_PATH_SEGMENTS + 1].join("."));
        assert!(matches!(parse(json!(deep)), TemplateError::BadPath { .. }));
        let many = "{{ a }}".repeat(MAX_REFERENCES + 1);
        assert_eq!(parse(json!(many)), TemplateError::TooManyReferences);
        assert!(parse(json!("{{ a")).to_string().contains("has no"));
        assert!(parse(json!("{{ }}")).to_string().contains("bad path"));
        assert!(
            TemplateError::TooManyReferences
                .to_string()
                .contains("at most")
        );
    }

    #[test]
    fn the_source_is_kept() {
        let source = json!({"a": "{{ input }}"});
        assert_eq!(Template::parse(&source).unwrap().source(), &source);
        assert_eq!(render(&source, &json!([1, 2]), &[]), json!({"a": [1, 2]}));
    }
}
