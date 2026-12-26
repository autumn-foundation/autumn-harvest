//! `cargo xtask audit signal-send-sites`: each plugin call of an engine
//! signal-send function sits in an allow list (issue #2972).
//!
//! A signal name under a reserved agent prefix answers an agent wait. Only
//! the answer route of its kind delivers one. Each generic ingress refuses
//! one before it sends. A route walk test proves that for each route. It
//! cannot see an ingress that calls an engine send function directly, such
//! as a Vantage form or the SQLite MCP Tasks answer.
//!
//! So this audit parses each `*.rs` file under
//! `crates/autumn-harvest-plugin/src` and lists each call of a function in
//! `SEND_FUNCTIONS`. Each call must match an entry of `SITES`, by file,
//! enclosing function and callee. The key holds no line number, so an edit
//! elsewhere in a file never churns the list. An entry also holds the count
//! of its calls. So a second call in a listed function fails too.
//!
//! An entry has one of two marks:
//!
//! - `reserved-checked`: each path to the call refuses a reserved name
//!   first. An answer route counts too. It admits only the prefixes of its
//!   own kind, under the answer grant.
//! - `embedder-api`: the call serves an embedder call, not an ingress. The
//!   embedder names the signal in its own code.
//!
//! The audit fails on a call that no entry lists, on a count that differs,
//! and on an entry that matches no call. Code under `#[cfg(test)]`, a
//! `#[test]` function and a file of a `#[cfg(test)]` module are skipped.
//! The audit reads the tokens of each macro call as well.
//!
//! Usage: `cargo xtask audit signal-send-sites [--self-test]`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::process::ExitCode;

use proc_macro2::{Delimiter, TokenStream, TokenTree};
use smop::prelude::*;
use syn::visit::{self, Visit};
use walkdir::WalkDir;

use crate::util::repo_root;

/// Arguments of `cargo xtask audit signal-send-sites`.
#[derive(Debug, Clone, Copy, Args)]
pub struct Args {
    /// Run the fixtures instead of the real tree.
    #[arg(long)]
    pub self_test: bool,
}

/// The tree that the audit reads, relative to the repository root.
const SOURCE_ROOT: &str = "crates/autumn-harvest-plugin/src";

/// How a call names its callee.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    /// A path call such as `signal::send_signal(..)`.
    Path,
    /// A method call such as `handle.signal_routed(..)`.
    Method,
    /// Either form.
    Any,
}

/// One engine signal-send function, by the name of its callee.
#[derive(Debug, Clone, Copy)]
struct SendFunction {
    name: &'static str,
    form: Form,
    /// The fewest arguments of a matching call. A method call does not
    /// count its receiver.
    min_args: usize,
}

const fn send(name: &'static str, form: Form, min_args: usize) -> SendFunction {
    SendFunction {
        name,
        form,
        min_args,
    }
}

/// Each engine signal-send function that the plugin can call.
///
/// The list has four groups:
///
/// - The Postgres engine functions of `autumn_harvest::signal` and
///   `autumn_harvest::execution`, with each `_with_codecs` and
///   `_with_metrics` variant.
/// - The `WorkflowContext` calls that signal another run.
/// - The send calls of the `autumn_harvest_sqlite` runtime.
/// - The send calls of the plugin `HarvestSqlite` handle, and the SQLite
///   signal-with-start reply that each SQLite ingress shares.
///
/// A plugin function can share a name with a send function. So a name that
/// a plugin function reuses counts in one form only. `signal_with_start`
/// counts as a method call, because the plugin trigger and driver functions
/// of that name are path calls. `signal` counts as a method call with four
/// arguments, the arity of `HarvestSqlite::signal`. A stop token and a race
/// builder have a `signal` method with fewer arguments.
///
/// `forward_signals_to_retry_attempt` is not on the list. It moves the
/// staged signals of a run to its retry, and it takes no signal name.
const SEND_FUNCTIONS: &[SendFunction] = &[
    // The Postgres engine.
    send("send_signal", Form::Any, 0),
    send("send_signal_with_codecs", Form::Any, 0),
    send("send_signal_idempotent", Form::Any, 0),
    send("send_signal_idempotent_with_codecs", Form::Any, 0),
    send("send_signal_to_live_attempt", Form::Any, 0),
    send("send_signal_to_live_attempt_with_codecs", Form::Any, 0),
    send("send_signal_from_resolved", Form::Any, 0),
    send("send_signal_from_resolved_with_codecs", Form::Any, 0),
    send("resolve_and_signal_by_workflow_id", Form::Any, 0),
    send(
        "resolve_and_signal_by_workflow_id_with_codecs",
        Form::Any,
        0,
    ),
    send("signal_with_start_workflow_execution", Form::Any, 0),
    send(
        "signal_with_start_workflow_execution_with_metrics",
        Form::Any,
        0,
    ),
    send(
        "signal_with_start_workflow_execution_with_metrics_and_codecs",
        Form::Any,
        0,
    ),
    // A workflow that signals another run.
    send("signal_external_workflow", Form::Any, 0),
    send("signal_external_workflow_with_idempotency", Form::Any, 0),
    send("signal_external_workflow_by_id", Form::Any, 0),
    send(
        "signal_external_workflow_by_id_with_idempotency",
        Form::Any,
        0,
    ),
    // The SQLite runtime. Its `send_signal` and `send_signal_idempotent`
    // share the names of the Postgres functions above.
    send("send_signal_as_of", Form::Any, 0),
    send("send_signal_by_workflow_id", Form::Any, 0),
    send("signal_with_start", Form::Method, 0),
    send("signal_with_start_sourced", Form::Method, 0),
    // The plugin SQLite handle and its shared reply.
    send("signal", Form::Method, 4),
    send("signal_routed", Form::Any, 0),
    send("signal_by_workflow_id", Form::Any, 0),
    send("signal_by_key", Form::Any, 0),
    send("signal_with_start_state", Form::Any, 0),
    send("signal_with_start_reply", Form::Any, 0),
    send("signal_with_start_outcome", Form::Any, 0),
    // The Postgres signal-with-start after its checks (issue #3049).
    send("signal_with_start_checked", Form::Any, 0),
];

/// Why a call of a send function is allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mark {
    /// Each path to the call refuses a reserved name first.
    ReservedChecked,
    /// The call serves an embedder call, not an ingress.
    EmbedderApi,
}

impl Mark {
    const fn label(self) -> &'static str {
        match self {
            Self::ReservedChecked => "reserved-checked",
            Self::EmbedderApi => "embedder-api",
        }
    }
}

/// One allowed call site: a file, its enclosing function and the callee.
#[derive(Debug, Clone, Copy)]
struct Site {
    /// The path relative to `SOURCE_ROOT`.
    file: &'static str,
    /// The enclosing function. A method is `Type::method`, and a function of
    /// an inline module is `module::function`.
    function: &'static str,
    callee: &'static str,
    /// The number of calls of `callee` in `function`.
    calls: usize,
    mark: Mark,
    /// Where the check runs, or why none is needed.
    reason: &'static str,
}

const fn site(
    file: &'static str,
    function: &'static str,
    callee: &'static str,
    mark: Mark,
    reason: &'static str,
) -> Site {
    Site {
        file,
        function,
        callee,
        calls: 1,
        mark,
        reason,
    }
}

use Mark::{EmbedderApi, ReservedChecked};

/// Each allowed call of a send function in the plugin.
///
/// Add an entry only when each path to the call refuses a reserved name
/// first, or when the call serves an embedder call. Name the check in its
/// reason.
const SITES: &[Site] = &[
    site(
        "api/signal_query.rs",
        "deliver_signal",
        "send_signal_from_resolved_with_codecs",
        ReservedChecked,
        "signal_workflow refuses a reserved name first, and the by-id route and the MCP \
         tool reach it through signal_workflow; an answer route admits only its kind",
    ),
    site(
        "api/signal_with_start.rs",
        "signal_with_start_workflow",
        "signal_with_start_checked",
        ReservedChecked,
        "the handler refuses a reserved name and type as its first step",
    ),
    site(
        "api/signal_with_start.rs",
        "signal_with_start_checked",
        "signal_with_start_workflow_execution_with_metrics_and_codecs",
        ReservedChecked,
        "both callers check first: the generic handler refuses a reserved name and \
         type, and the post-terminal route names only its fixed compensation signal",
    ),
    site(
        "api/agent_compensation.rs",
        "start_compensation",
        "signal_with_start_checked",
        ReservedChecked,
        "the post-terminal route sends only the fixed undo_request signal of \
         agent_compensation, under the answer grant (issue #3049)",
    ),
    site(
        "ui/workflow_actions.rs",
        "signal_workflow_ui",
        "send_signal_with_codecs",
        ReservedChecked,
        "the Vantage signal form refuses a reserved name before the send",
    ),
    site(
        "sqlite/ui_pages/actions.rs",
        "signal",
        "signal_routed",
        ReservedChecked,
        "the SQLite Vantage signal form refuses a reserved name before the send",
    ),
    site(
        "mcp_tasks.rs",
        "sqlite_tasks::answer",
        "signal_routed",
        ReservedChecked,
        "the answer checks the name again before the send",
    ),
    site(
        "sqlite/api.rs",
        "signal_with_start",
        "signal_with_start_state",
        ReservedChecked,
        "the SQLite handler refuses a reserved name and type as its first step",
    ),
    site(
        "sqlite/api.rs",
        "signal_with_start_reply",
        "signal_with_start_outcome",
        ReservedChecked,
        "its one caller, triggers::signal_with_start, refuses a reserved name and type first",
    ),
    site(
        "sqlite/api.rs",
        "signal_with_start_outcome",
        "signal_with_start_state",
        ReservedChecked,
        "both callers check first: signal_with_start_reply serves the checked \
         trigger, and the post-terminal route names only its fixed signal",
    ),
    site(
        "sqlite/answers.rs",
        "compensation",
        "signal_with_start_outcome",
        ReservedChecked,
        "the SQLite post-terminal route sends only the fixed undo_request signal of \
         agent_compensation, under the answer grant (issue #3049)",
    ),
    site(
        "sqlite/api.rs",
        "deliver_to_exec",
        "signal_routed",
        ReservedChecked,
        "the SQLite signal handler refuses a reserved name first; \
         an answer route admits only the prefixes of its kind",
    ),
    site(
        "sqlite/api.rs",
        "deliver_by_key",
        "signal_by_key",
        ReservedChecked,
        "the SQLite by-id signal handler refuses a reserved name first; \
         an answer route admits only the prefixes of its kind",
    ),
    site(
        "sqlite/triggers.rs",
        "signal_with_start",
        "signal_with_start_reply",
        ReservedChecked,
        "the webhook and connector trigger refuses a reserved name and type first",
    ),
    site(
        "sqlite/agent.rs",
        "send",
        "signal_by_workflow_id",
        EmbedderApi,
        "the embedder sends an op; Agent::urgency_signal fixes the name",
    ),
    site(
        "sqlite/agent.rs",
        "signal",
        "signal_with_start",
        EmbedderApi,
        "the embedder sends an op; the name is ENTITY_OP_SIGNAL",
    ),
    site(
        "sqlite/agent.rs",
        "reload_profiles",
        "signal_by_workflow_id",
        EmbedderApi,
        "the embedder reloads profiles; the name is ENTITY_OP_SIGNAL",
    ),
    site(
        "sqlite/agent.rs",
        "decide",
        "signal_by_workflow_id",
        EmbedderApi,
        "the embedder answers an approval wait in its own code",
    ),
    site(
        "sqlite/handle.rs",
        "HarvestSqlite::signal_with_start",
        "signal_with_start_state",
        EmbedderApi,
        "a handle method of the embedder API",
    ),
    site(
        "sqlite/handle.rs",
        "HarvestSqlite::signal",
        "signal_routed",
        EmbedderApi,
        "a handle method of the embedder API",
    ),
    site(
        "sqlite/handle.rs",
        "HarvestSqlite::signal_routed",
        "signal",
        EmbedderApi,
        "a handle method of the embedder API; a front handle sends the call to the driver",
    ),
    site(
        "sqlite/front.rs",
        "apply",
        "signal_routed",
        EmbedderApi,
        "the driver runs a front write that a handle method of a front process sent",
    ),
    site(
        "sqlite/handle.rs",
        "HarvestSqlite::signal_by_workflow_id",
        "signal_by_key",
        EmbedderApi,
        "a handle method of the embedder API",
    ),
    site(
        "sqlite/handle.rs",
        "HarvestSqlite::signal_by_key",
        "signal_by_key",
        EmbedderApi,
        "a handle method of the embedder API; a front handle sends the call to the driver",
    ),
    site(
        "sqlite/front.rs",
        "apply",
        "signal_by_key",
        EmbedderApi,
        "the driver runs a front write that a handle method of a front process sent",
    ),
    site(
        "sqlite/driver.rs",
        "handle",
        "signal_by_workflow_id",
        EmbedderApi,
        "the driver runs a command that a handle method sent",
    ),
    site(
        "sqlite/driver.rs",
        "signal",
        "send_signal_idempotent",
        EmbedderApi,
        "the driver runs a command that a handle method sent",
    ),
    site(
        "sqlite/driver.rs",
        "signal_with_start",
        "signal_with_start_sourced",
        EmbedderApi,
        "the driver runs a command that a handle method sent",
    ),
    site(
        "sqlite/driver.rs",
        "signal_by_workflow_id",
        "send_signal_by_workflow_id",
        EmbedderApi,
        "the driver runs a command that a handle method sent",
    ),
    site(
        "sqlite/driver.rs",
        "signal_by_workflow_id",
        "send_signal_idempotent",
        EmbedderApi,
        "the driver runs a command that a handle method sent",
    ),
];

/// One call of a send function that the audit found.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Call {
    file: String,
    function: String,
    callee: &'static str,
}

/// Returns the send function that a call of `name` in `form` matches.
fn send_function(name: &str, form: Form, args: usize) -> Option<&'static str> {
    SEND_FUNCTIONS
        .iter()
        .find(|f| f.name == name && (f.form == Form::Any || f.form == form) && args >= f.min_args)
        .map(|f| f.name)
}

/// Whether the tokens of a `cfg` attribute select test code only.
///
/// `cfg(test)` and `cfg(all(.., test, ..))` do. `cfg(not(test))` and
/// `cfg(any(test, ..))` do not.
fn cfg_is_test(tokens: &TokenStream) -> bool {
    let trees: Vec<TokenTree> = tokens.clone().into_iter().collect();
    match trees.as_slice() {
        [TokenTree::Ident(ident)] => ident == "test",
        [TokenTree::Ident(ident), TokenTree::Group(group)] if ident == "all" => group
            .stream()
            .into_iter()
            .any(|tree| matches!(tree, TokenTree::Ident(ref ident) if ident == "test")),
        _ => false,
    }
}

/// Whether the attributes mark an item as test code.
fn is_test_code(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        let path = attr.path();
        if path.is_ident("cfg") {
            return attr
                .meta
                .require_list()
                .is_ok_and(|list| cfg_is_test(&list.tokens));
        }
        path.segments
            .last()
            .is_some_and(|segment| segment.ident == "test")
    })
}

/// The name of the type that an `impl` block implements.
fn type_name(ty: &syn::Type) -> String {
    match ty {
        syn::Type::Path(path) => path
            .path
            .segments
            .last()
            .map_or_else(String::new, |segment| segment.ident.to_string()),
        syn::Type::Reference(reference) => type_name(&reference.elem),
        _ => "_".to_string(),
    }
}

/// Collects the calls of send functions in one file.
struct Collector<'a> {
    file: &'a str,
    scope: Vec<String>,
    calls: Vec<Call>,
}

impl Collector<'_> {
    fn record(&mut self, name: &str, form: Form, args: usize) {
        if let Some(callee) = send_function(name, form, args) {
            self.calls.push(Call {
                file: self.file.to_string(),
                function: self.scope.join("::"),
                callee,
            });
        }
    }

    fn scoped(&mut self, name: String, visit: impl FnOnce(&mut Self)) {
        self.scope.push(name);
        visit(self);
        self.scope.pop();
    }

    /// Reads the tokens of a macro call. A callee name followed by a
    /// parenthesized group is a call. A `.` before the name makes it a
    /// method call.
    fn scan_tokens(&mut self, tokens: TokenStream) {
        let trees: Vec<TokenTree> = tokens.into_iter().collect();
        for (i, tree) in trees.iter().enumerate() {
            match tree {
                TokenTree::Group(group) => self.scan_tokens(group.stream()),
                TokenTree::Ident(ident) => {
                    let Some(TokenTree::Group(args)) = trees.get(i + 1) else {
                        continue;
                    };
                    if args.delimiter() != Delimiter::Parenthesis {
                        continue;
                    }
                    let previous = i.checked_sub(1).and_then(|j| trees.get(j));
                    let form = match previous {
                        Some(TokenTree::Punct(punct)) if punct.as_char() == '.' => Form::Method,
                        Some(TokenTree::Ident(word)) if word == "fn" => continue,
                        _ => Form::Path,
                    };
                    self.record(&ident.to_string(), form, argument_count(&args.stream()));
                }
                TokenTree::Punct(_) | TokenTree::Literal(_) => {}
            }
        }
    }
}

/// The number of comma-separated arguments in a call group.
fn argument_count(tokens: &TokenStream) -> usize {
    let mut count = 0;
    let mut pending = false;
    for tree in tokens.clone() {
        match tree {
            TokenTree::Punct(punct) if punct.as_char() == ',' => {
                count += usize::from(pending);
                pending = false;
            }
            _ => pending = true,
        }
    }
    count + usize::from(pending)
}

impl<'ast> Visit<'ast> for Collector<'_> {
    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        if is_test_code(&item.attrs) {
            return;
        }
        self.scoped(item.ident.to_string(), |this| {
            visit::visit_item_mod(this, item);
        });
    }

    fn visit_item_fn(&mut self, item: &'ast syn::ItemFn) {
        if is_test_code(&item.attrs) {
            return;
        }
        self.scoped(item.sig.ident.to_string(), |this| {
            visit::visit_item_fn(this, item);
        });
    }

    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        if is_test_code(&item.attrs) {
            return;
        }
        self.scoped(type_name(&item.self_ty), |this| {
            visit::visit_item_impl(this, item);
        });
    }

    fn visit_item_trait(&mut self, item: &'ast syn::ItemTrait) {
        if is_test_code(&item.attrs) {
            return;
        }
        self.scoped(item.ident.to_string(), |this| {
            visit::visit_item_trait(this, item);
        });
    }

    fn visit_impl_item_fn(&mut self, item: &'ast syn::ImplItemFn) {
        if is_test_code(&item.attrs) {
            return;
        }
        self.scoped(item.sig.ident.to_string(), |this| {
            visit::visit_impl_item_fn(this, item);
        });
    }

    fn visit_trait_item_fn(&mut self, item: &'ast syn::TraitItemFn) {
        if is_test_code(&item.attrs) {
            return;
        }
        self.scoped(item.sig.ident.to_string(), |this| {
            visit::visit_trait_item_fn(this, item);
        });
    }

    fn visit_expr_method_call(&mut self, call: &'ast syn::ExprMethodCall) {
        self.record(&call.method.to_string(), Form::Method, call.args.len());
        visit::visit_expr_method_call(self, call);
    }

    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        if let syn::Expr::Path(path) = call.func.as_ref()
            && let Some(segment) = path.path.segments.last()
        {
            self.record(&segment.ident.to_string(), Form::Path, call.args.len());
        }
        visit::visit_expr_call(self, call);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        self.scan_tokens(mac.tokens.clone());
        visit::visit_macro(self, mac);
    }
}

/// Returns each call of a send function in `source`.
///
/// # Errors
///
/// Fails when `source` does not parse as a Rust file.
fn calls_in(file: &str, source: &str) -> Result<Vec<Call>> {
    let parsed = syn::parse_file(source).with_context(|| format!("parsing {file}"))?;
    let mut collector = Collector {
        file,
        scope: Vec::new(),
        calls: Vec::new(),
    };
    collector.visit_file(&parsed);
    Ok(collector.calls)
}

/// The directory of the child modules of the file `rel`.
fn module_dir(rel: &Path) -> PathBuf {
    let parent = rel.parent().map_or_else(PathBuf::new, Path::to_path_buf);
    match rel.file_stem().and_then(|stem| stem.to_str()) {
        Some("lib" | "main" | "mod") | None => parent,
        Some(stem) => parent.join(stem),
    }
}

/// The value of a `#[path = ".."]` attribute, if any.
fn path_attribute(attrs: &[syn::Attribute]) -> Option<String> {
    attrs.iter().find_map(|attr| {
        if !attr.path().is_ident("path") {
            return None;
        }
        let syn::Meta::NameValue(value) = &attr.meta else {
            return None;
        };
        let syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(lit),
            ..
        }) = &value.value
        else {
            return None;
        };
        Some(lit.value())
    })
}

/// Adds the files of each `#[cfg(test)] mod name;` in `items` to `found`.
///
/// `inline` is the path of the inline modules around `items`.
fn test_module_files(rel: &Path, inline: &Path, items: &[syn::Item], found: &mut Vec<PathBuf>) {
    for item in items {
        let syn::Item::Mod(module) = item else {
            continue;
        };
        if let Some((_, content)) = &module.content {
            let inner = inline.join(module.ident.to_string());
            test_module_files(rel, &inner, content, found);
            continue;
        }
        if !is_test_code(&module.attrs) {
            continue;
        }
        let name = module.ident.to_string();
        match path_attribute(&module.attrs) {
            Some(path) if inline.as_os_str().is_empty() => {
                let parent = rel.parent().map_or_else(PathBuf::new, Path::to_path_buf);
                found.push(parent.join(path));
            }
            Some(path) => found.push(module_dir(rel).join(inline).join(path)),
            None => {
                let dir = module_dir(rel).join(inline);
                found.push(dir.join(format!("{name}.rs")));
                found.push(dir.join(&name).join("mod.rs"));
            }
        }
    }
}

/// Whether `rel` is a test module file, or lies under one.
fn under_test_module(rel: &Path, test_files: &[PathBuf]) -> bool {
    test_files
        .iter()
        .any(|test| rel == test || rel.starts_with(module_dir(test)))
}

/// Returns each `*.rs` file under `root`, relative to it, in sorted order.
fn rust_files(root: &Path) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = WalkDir::new(root)
        .min_depth(1)
        .into_iter()
        .filter_map(std::result::Result::ok)
        .filter(|entry| entry.file_type().is_file())
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "rs"))
        .filter_map(|entry| entry.path().strip_prefix(root).ok().map(Path::to_path_buf))
        .collect();
    found.sort_by(|a, b| a.components().cmp(b.components()));
    found
}

/// The path of `rel` with `/` separators, as `SITES` writes it.
fn slash_path(rel: &Path) -> String {
    rel.components()
        .filter_map(|component| match component {
            Component::Normal(part) => part.to_str(),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// Returns each call of a send function in the tree at `src`.
///
/// # Errors
///
/// Fails when a file cannot be read or does not parse.
fn calls_in_tree(src: &Path) -> Result<Vec<Call>> {
    let files = rust_files(src);
    let mut parsed = Vec::new();
    let mut test_files = Vec::new();
    for rel in files {
        let source = std::fs::read_to_string(src.join(&rel))
            .with_context(|| format!("reading {}", rel.display()))?;
        let file =
            syn::parse_file(&source).with_context(|| format!("parsing {}", rel.display()))?;
        test_module_files(&rel, Path::new(""), &file.items, &mut test_files);
        parsed.push((rel, source));
    }
    let mut calls = Vec::new();
    for (rel, source) in parsed {
        if under_test_module(&rel, &test_files) {
            continue;
        }
        calls.extend(calls_in(&slash_path(&rel), &source)?);
    }
    calls.sort();
    Ok(calls)
}

/// Returns a failure for each call that `sites` does not list, and for
/// each entry of `sites` that matches no call.
fn check(calls: &[Call], sites: &[Site]) -> Vec<String> {
    let mut found: BTreeMap<(&str, &str, &str), usize> = BTreeMap::new();
    for call in calls {
        *found
            .entry((call.file.as_str(), call.function.as_str(), call.callee))
            .or_insert(0) += 1;
    }
    let mut listed: BTreeMap<(&str, &str, &str), &Site> = BTreeMap::new();
    let mut failures = Vec::new();
    for site in sites {
        if listed
            .insert((site.file, site.function, site.callee), site)
            .is_some()
        {
            failures.push(format!(
                "SITES: {} `{}` -> `{}` is listed twice. Merge the entries.",
                site.file, site.function, site.callee
            ));
        }
    }
    for (&(file, function, callee), &count) in &found {
        match listed.get(&(file, function, callee)) {
            None => failures.push(format!(
                "{SOURCE_ROOT}/{file}: `{function}` calls the signal-send function `{callee}`, \
                 and SITES does not list it. Refuse a reserved signal name before the call, \
                 then add an entry marked reserved-checked or embedder-api."
            )),
            Some(site) if site.calls != count => failures.push(format!(
                "{SOURCE_ROOT}/{file}: `{function}` calls `{callee}` {count} time(s), and \
                 SITES lists {}. Check each new call, then update the count.",
                site.calls
            )),
            Some(_) => {}
        }
    }
    let seen: BTreeSet<(&str, &str, &str)> = found.keys().copied().collect();
    for (key, site) in &listed {
        if !seen.contains(key) {
            failures.push(format!(
                "SITES: {} `{}` -> `{}` matches no call. Remove the entry.",
                site.file, site.function, site.callee
            ));
        }
    }
    failures
}

/// The calls of one fixture, as `(function, callee)` pairs.
fn fixture_calls(source: &str) -> Result<Vec<(String, &'static str)>> {
    Ok(calls_in("f.rs", source)?
        .into_iter()
        .map(|call| (call.function, call.callee))
        .collect())
}

/// Exercises each rule on fixtures.
fn self_test() -> Result<()> {
    let unclassified = "async fn forge(conn: &mut Conn) {\n    \
        send_signal_with_codecs(conn, id, \"tool_approval:0:0:c1\", payload, codecs).await;\n}\n";
    let calls = calls_in("ui/forge.rs", unclassified)?;
    ensure!(calls.len() == 1, "{calls:?}");
    let failures = check(&calls, &[]);
    ensure!(
        failures.len() == 1 && failures[0].contains("SITES does not list it"),
        "{failures:?}"
    );
    let listed = [site(
        "ui/forge.rs",
        "forge",
        "send_signal_with_codecs",
        ReservedChecked,
        "fixture",
    )];
    ensure!(check(&calls, &listed).is_empty());
    ensure!(!check(&[], &listed).is_empty(), "a stale entry fails");
    let twice = [calls.clone(), calls].concat();
    ensure!(!check(&twice, &listed).is_empty(), "a second call fails");

    let forms = "impl HarvestSqlite {\n    \
        async fn signal(&self) { self.signal_routed(a, b, c, d).await; }\n}\n\
        fn stop(token: &Stop) { token.signal(); signal(a, b, c, d); }\n\
        fn wrapper() { crate::sqlite::triggers::signal_with_start(h, a, b, c, d, e); }\n\
        fn method(h: &H) { h.signal(a, b, c, d); h.signal_with_start(p); }\n\
        mod sqlite_tasks { fn answer() { tokio::join!(h.signal_routed(a, b, c, d)); } }\n";
    let found = fixture_calls(forms)?;
    let expected = [
        ("HarvestSqlite::signal".to_string(), "signal_routed"),
        ("method".to_string(), "signal"),
        ("method".to_string(), "signal_with_start"),
        ("sqlite_tasks::answer".to_string(), "signal_routed"),
    ];
    ensure!(found == expected, "{found:?}");

    let tests = "#[cfg(test)]\nmod tests { fn a() { send_signal(c, i, n, p); } }\n\
        #[test]\nfn b() { send_signal(c, i, n, p); }\n\
        #[cfg(not(test))]\nfn c() { send_signal(c, i, n, p); }\n";
    let found = fixture_calls(tests)?;
    ensure!(found == [("c".to_string(), "send_signal")], "{found:?}");
    Ok(())
}

/// Runs `cargo xtask audit signal-send-sites`.
pub fn run(args: Args) -> Result<ExitCode> {
    if args.self_test {
        return match self_test() {
            Ok(()) => {
                println!("signal-send-sites self-test passed");
                Ok(ExitCode::SUCCESS)
            }
            Err(error) => {
                eprintln!("signal-send-sites self-test failed: {error:#}");
                Ok(ExitCode::FAILURE)
            }
        };
    }
    let calls = calls_in_tree(&repo_root().join(SOURCE_ROOT))?;
    let failures = check(&calls, SITES);
    for failure in &failures {
        println!("{failure}");
    }
    if failures.is_empty() {
        for entry in SITES {
            println!(
                "{} `{}` -> `{}`: {} ({})",
                entry.file,
                entry.function,
                entry.callee,
                entry.mark.label(),
                entry.reason
            );
        }
        println!(
            "signal-send-sites: {} call(s) of a signal-send function, each classified",
            calls.len()
        );
        return Ok(ExitCode::SUCCESS);
    }
    println!("signal-send-sites: {} failure(s)", failures.len());
    Ok(ExitCode::FAILURE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_self_test_passes() -> Result<()> {
        self_test()
    }

    #[test]
    fn an_unclassified_send_signal_with_codecs_call_fails_in_a_tree() -> Result<()> {
        let dir = fs::temp_dir()?;
        let src = dir.path();
        std::fs::create_dir_all(src.join("ui"))?;
        std::fs::create_dir_all(src.join("api"))?;
        fs::write_string(
            src.join("lib.rs"),
            "mod ui;\n#[cfg(test)]\nmod tests;\n#[cfg(test)]\n#[path = \"api/fx.rs\"]\nmod fx;\n",
        )?;
        fs::write_string(
            src.join("ui/forms.rs"),
            "pub async fn answer_form(conn: &mut Conn) {\n    \
             autumn_harvest::signal::send_signal_with_codecs(conn, id, name, p, c).await;\n}\n",
        )?;
        let in_tests = "fn t() { send_signal_with_codecs(c, i, n, p, k); }\n";
        fs::write_string(src.join("tests.rs"), in_tests)?;
        fs::write_string(src.join("api/fx.rs"), in_tests)?;
        let calls = calls_in_tree(src)?;
        assert_eq!(
            calls,
            [Call {
                file: "ui/forms.rs".to_string(),
                function: "answer_form".to_string(),
                callee: "send_signal_with_codecs",
            }]
        );
        let failures = check(&calls, SITES);
        assert!(
            failures
                .iter()
                .any(|f| f.contains("ui/forms.rs: `answer_form` calls the signal-send function")),
            "{failures:?}"
        );
        Ok(())
    }

    #[test]
    fn each_site_names_a_send_function() {
        for entry in SITES {
            assert!(
                SEND_FUNCTIONS.iter().any(|f| f.name == entry.callee),
                "{entry:?}"
            );
            assert!(entry.calls > 0, "{entry:?}");
            assert!(!entry.reason.is_empty(), "{entry:?}");
        }
    }
}
