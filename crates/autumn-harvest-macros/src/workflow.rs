//! `#[workflow]` attribute macro implementation.
//!
//! Emits the original function unchanged plus a companion:
//!   `pub fn __autumn_workflow_info_{name}() -> ::autumn_harvest::WorkflowInfo`

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{ItemFn, LitStr, parse::Parser as _, spanned::Spanned as _};

use crate::parse_byte_size_macro;

/// Compile-time check that a duration literal is parseable by the runtime
/// `::autumn_harvest::task_duration` helper (`<digits><s|m|h|d>` runs, non-zero).
///
/// Mirrors `autumn_harvest::task_duration`'s accepted format so an invalid
/// `#[workflow(debounce(window = ..., max_wait = ...))]` literal is rejected as a
/// build error rather than panicking at registration via the emitted `.expect`.
/// Kept intentionally permissive/identical to the runtime parser; the runtime
/// `.expect` remains as a defensive backstop.
use crate::attr_util::is_valid_task_duration;

// ---------------------------------------------------------------------------
// Attribute parsing
// ---------------------------------------------------------------------------

struct ConcurrencyArgs {
    key_expr: String,
    limit: u32,
    /// Overflow strategy (issue #811). `None` = the default `Defer`.
    on_conflict: Option<String>,
}

struct DebounceArgs {
    key_expr: String,
    window: String,
    max_wait: Option<String>,
}

struct BatchArgs {
    key_expr: String,
    max_size: u32,
    max_wait: String,
}

struct ThrottleArgs {
    rate: String,
    burst: Option<f64>,
    key: Option<String>,
    schedule_to_start: Option<String>,
}

/// The LLM budget keys of `quota(...)` (issue #1997). Each maps to the
/// `QuotaPolicy` builder of the same name with a `with_` prefix.
const LLM_QUOTA_KEYS: [&str; 5] = [
    "max_run_llm_tokens",
    "max_run_llm_cost_usd_micros",
    "max_tenant_llm_tokens",
    "max_tenant_llm_cost_usd_micros",
    "tenant_llm_window_secs",
];

/// Per-tenant resource quota (issue #946). `key` is required. Each admission
/// cap and each LLM cap (issue #1997) is optional, as in the `with_*` builder
/// chain of `QuotaPolicy`.
struct QuotaArgs {
    key_expr: String,
    max_active_executions: Option<u32>,
    /// The LLM caps and the tenant window (issue #1997), in the order of
    /// [`LLM_QUOTA_KEYS`].
    llm: [Option<u64>; 5],
    /// Parsed at attribute-parse time via [`parse_byte_size_macro`] (e.g.
    /// `"10MiB"` -> `10_485_760`), as for `#[workflow(max_input_bytes)]`. A
    /// typo is a build error, not a registration-time panic.
    max_history_bytes: Option<u64>,
    max_dead_letters: Option<u32>,
}

/// Validate a rate string like `"100/m"` at macro-expansion time so a typo is a
/// build error, not a registration-time panic from the emitted `.expect(...)`.
/// Mirrors the runtime `autumn_harvest::throttle::parse_rate` grammar.
fn is_valid_rate(s: &str) -> bool {
    let Some((count, unit)) = s.split_once('/') else {
        return false;
    };
    let Ok(n) = count.trim().parse::<f64>() else {
        return false;
    };
    n.is_finite() && n > 0.0 && matches!(unit.trim(), "s" | "m" | "h")
}

/// The per-period count of an already-validated rate string (e.g. `"100/m"`
/// -> `100.0`, `"0.5/s"` -> `0.5`). Call it only after [`is_valid_rate`]
/// accepts the string. It mirrors the runtime parsing of
/// `autumn_harvest::throttle::RateSpec::per_period_count`. So the compile-time
/// check agrees with the defaulted-burst rejection of
/// `ThrottlePolicy::from_rate_str` (issue #607).
fn rate_per_period_count(s: &str) -> f64 {
    s.split_once('/')
        .and_then(|(count, _unit)| count.trim().parse::<f64>().ok())
        .unwrap_or(0.0)
}

struct WorkflowAttrs {
    execution_timeout: Option<String>,
    /// Chain-scoped lifetime cap (issue #617). Parsed from
    /// `#[workflow(chain_execution_timeout = "7d")]`. Stored as
    /// `WorkflowInfo::chain_execution_timeout: Option<Duration>`. Distinct from
    /// `execution_timeout`: anchored at the first run's start and carried verbatim
    /// across every continue-as-new.
    chain_execution_timeout: Option<String>,
    /// Soft SLA budget (issue #487). Parsed from `#[workflow(sla = "2h")]`.
    /// Stored as `WorkflowInfo::sla: Option<Duration>`.
    sla: Option<String>,
    concurrency: Option<ConcurrencyArgs>,
    /// Trailing-edge debounce policy (issue #499). Parsed from
    /// `#[workflow(debounce(key = "input.tenant_id", window = "30s", max_wait = "5m"))]`.
    debounce: Option<DebounceArgs>,
    /// Event batching policy (issue #518). Parsed from
    /// `#[workflow(batch(key = "input.tenant_id", max_size = 10, max_wait = "30s"))]`.
    batch: Option<BatchArgs>,
    /// Start-throttle policy (issue #607). Parsed from
    /// `#[workflow(throttle(rate = "100/m", burst = 20, key = "input.tenant_id", schedule_to_start = "5m"))]`.
    throttle: Option<ThrottleArgs>,
    /// Per-tenant resource quota (issue #946). Parsed from
    /// `#[workflow(quota(key = "input.tenant_id", max_active_executions = 100,
    /// max_history_bytes = "10MiB", max_dead_letters = 50))]`. `key` is
    /// required. Each cap is optional.
    quota: Option<QuotaArgs>,
    /// Per-workflow-type cap override in bytes (issue #252). Parsed from
    /// `#[workflow(max_input_bytes = "8MiB")]` at compile time.
    max_input_bytes: Option<u64>,
    owner: Option<String>,
    runbook: Option<String>,
    severity: Option<String>,
    /// Human-readable description for operator/UI discovery (issue #373).
    /// Parsed from `#[workflow(description = "...")]`.
    description: Option<String>,
    allow_nondeterministic_apis: bool,
    /// Workflow-level retry policy (issue #523).
    /// Parsed from `#[workflow(retry = RetryPolicy::exponential(3, Duration::from_secs(1)))]`.
    retry: Option<syn::Expr>,
    /// Opt-in MCP tool exposure (issue #597). Parsed from `#[workflow(mcp)]`
    /// or `#[workflow(mcp = true)]`. Only sets `WorkflowInfo::mcp` — the
    /// macro never emits `::autumn_web::` paths.
    mcp: bool,
    /// MCP export hints of the `start_{wf}` tool (issue #3064). Parsed from
    /// `reversibility = "..."`, `additive_only` and `idempotent`. Each one
    /// needs `mcp`. Only sets `WorkflowInfo::mcp_hints`.
    mcp_hints: McpHintArgs,
    /// Opt-in declared activity dependencies (issue #802). Parsed from
    /// `#[workflow(activities = [send_email, charge_card])]` and stored as
    /// `WorkflowInfo::declared_activities`, which deploy-time preflight
    /// resolves against the registered activity catalog.
    ///
    /// `None` = the attribute was absent (did not opt in); `Some(vec![])` = an
    /// explicitly empty declaration. The distinction is load-bearing: only the
    /// former is skipped by preflight.
    declared_activities: Option<Vec<String>>,
    /// Opt-in declared child-workflow dependencies (issue #802). Parsed from
    /// `#[workflow(children = [generate_report])]`; same three-state semantics
    /// as `declared_activities`, resolved against the workflow catalog.
    declared_children: Option<Vec<String>>,
}

/// The MCP export hint arguments of `#[workflow(mcp)]` (issue #3064).
///
/// Each field keeps the span of its argument, so an error points at the
/// argument that caused it. `None` means that the argument was absent.
#[derive(Default)]
struct McpHintArgs {
    /// The class name from `reversibility = "..."`, already checked.
    reversibility: Option<(String, proc_macro2::Span)>,
    /// The value of `additive_only`.
    additive_only: Option<(bool, proc_macro2::Span)>,
    /// The value of `idempotent`.
    idempotent: Option<(bool, proc_macro2::Span)>,
}

/// The class names that `reversibility = "..."` accepts. They match the
/// variants of `autumn_harvest::McpReversibility`. The agent wire value
/// `unknown` is not declarable.
const MCP_REVERSIBILITY_CLASSES: [&str; 3] = ["clean", "residue", "irreversible"];

impl McpHintArgs {
    /// The first argument that is present, for the error of a workflow that
    /// is not exposed over MCP.
    fn first_present(&self) -> Option<(&'static str, proc_macro2::Span)> {
        if let Some((_, span)) = &self.reversibility {
            return Some(("reversibility", *span));
        }
        if let Some((_, span)) = &self.additive_only {
            return Some(("additive_only", *span));
        }
        self.idempotent.map(|(_, span)| ("idempotent", span))
    }

    /// The `::autumn_harvest::McpHints` expression of the arguments.
    fn to_tokens(&self) -> TokenStream {
        let mut expr = quote! { ::autumn_harvest::McpHints::DEFAULT };
        if let Some((class, _)) = &self.reversibility {
            let variant = match class.as_str() {
                "clean" => quote! { Clean },
                "residue" => quote! { Residue },
                _ => quote! { Irreversible },
            };
            expr =
                quote! { #expr.with_reversibility(::autumn_harvest::McpReversibility::#variant) };
        }
        if let Some((value, _)) = self.additive_only {
            expr = quote! { #expr.with_additive_only(#value) };
        }
        if let Some((value, _)) = self.idempotent {
            expr = quote! { #expr.with_idempotent(#value) };
        }
        expr
    }
}

/// Refuse a second copy of an MCP hint argument. A second copy would
/// silently replace the first.
fn reject_duplicate_hint<T>(
    meta: &syn::meta::ParseNestedMeta<'_>,
    existing: Option<&T>,
    attr_name: &str,
) -> syn::Result<()> {
    if existing.is_some() {
        return Err(meta.error(format!(
            "duplicate `{attr_name}` attribute; declare it at most once"
        )));
    }
    Ok(())
}

/// Parse a bracketed dependency list — `[send_email, billing::charge_card, "raw_name"]`.
///
/// Each element is a path or a string literal. A path's **last segment** is
/// the registered name. Neither `#[workflow]` nor `#[activity]` has a
/// `name = "..."` rename attribute, so the fn ident always *is* the name. A
/// string literal names a handler dispatched by
/// `ctx.execute_activity_raw("...", …)` that is not an identifier in scope.
///
/// The two forms are equivalent. The compiler does not name-resolve a path, so
/// a typo stays a *preflight* failure, the deploy-time failure mode of issue
/// #802. A compile error would also force the author to import every
/// dependency.
fn parse_dependency_list(
    meta: &syn::meta::ParseNestedMeta<'_>,
    attr_name: &str,
) -> syn::Result<Vec<String>> {
    // Catch `activities(send_email)` before `meta.value()` turns it into a bare
    // "expected `=`" that names neither the attribute nor the correct shape.
    if meta.input.peek(syn::token::Paren) {
        return Err(meta.error(dependency_list_shape_hint(attr_name)));
    }
    let value = meta.value()?;
    // Catch `activities = "send_email"` before `bracketed!` turns it into a bare
    // "expected square brackets".
    if !value.peek(syn::token::Bracket) {
        return Err(value.error(dependency_list_shape_hint(attr_name)));
    }
    let parsed: DependencyList = value.parse()?;

    let mut names = Vec::with_capacity(parsed.items.len());
    for item in parsed.items {
        let (name, span) = match item {
            DependencyItem::Path(path) => {
                let segment = path.segments.last().ok_or_else(|| {
                    syn::Error::new_spanned(
                        &path,
                        format!("`{attr_name}` entry has no path segment"),
                    )
                })?;
                (segment.ident.to_string(), segment.ident.span())
            }
            DependencyItem::Literal(lit) => (lit.value(), lit.span()),
        };
        if name.trim().is_empty() {
            return Err(syn::Error::new(
                span,
                format!("`{attr_name}` entry must be a non-empty name"),
            ));
        }
        names.push(name);
    }
    Ok(names)
}

/// Lower a parsed dependency list to the `Option<&'static [&'static str]>` the
/// `WorkflowInfo` field holds (issue #802).
///
/// `None` (the attribute was never written) lowers to `Option::None`; `Some([])`
/// (an explicitly empty `activities = []`) lowers to `Some(&[])`, so the
/// three-state semantics survive the macro boundary. The emitted array of string
/// literals is a constant expression, so rvalue static promotion gives it
/// `'static` with no allocation — keeping `WorkflowInfo` clone-cheap.
fn declaration_expr(declared: Option<&[String]>) -> proc_macro2::TokenStream {
    declared.map_or_else(
        || quote! { ::std::option::Option::None },
        |names| {
            let names = names.iter().map(String::as_str);
            quote! { ::std::option::Option::Some(&[#(#names),*]) }
        },
    )
}

/// Reject a repeated `activities` / `children` key.
///
/// Every other `#[workflow]` attribute is last-wins, which is merely surprising
/// for a scalar. Here it would silently **weaken a safety check**.
/// `activities = [missing_handler], activities = []` records only the empty
/// list. Preflight then passes, though the first declaration named an
/// unregistered handler. That is the deploy-time miss this attribute exists
/// to catch, so fail loud. Rejecting rather than merging is deliberate. A
/// repeated key is a mistake (a copy-paste, or a badly resolved merge).
/// Silently concatenating would accept two lists the author believed were one.
fn reject_duplicate_dependency_attr<T>(
    meta: &syn::meta::ParseNestedMeta<'_>,
    existing: Option<&T>,
    attr_name: &str,
) -> syn::Result<()> {
    if existing.is_some() {
        return Err(meta.error(format!(
            "`{attr_name}` is declared more than once — merge the entries into a single \
             `{attr_name} = [...]` list; a repeated key would silently discard the earlier \
             declaration and weaken the deploy-time preflight check"
        )));
    }
    Ok(())
}

/// Human-facing hint for the two most likely wrong-container mistakes.
///
/// `#[workflow]`'s existing vocabulary has exactly two container idioms:
/// `key = "string"` (`owner`, `runbook`, `severity`, `description`) and
/// `key(a = .., b = ..)` (`concurrency`, `debounce`, `batch`, `throttle`).
/// `activities`/`children` introduce a third, `key = [..]`. An author who
/// copies either existing form gets a raw `syn` error ("expected square
/// brackets" / "expected `=`"). It names neither the attribute nor the correct
/// shape. So both wrong-container forms get this message instead.
fn dependency_list_shape_hint(attr_name: &str) -> String {
    let example = if attr_name == "children" {
        "generate_report"
    } else {
        "send_email, charge_card"
    };
    format!(
        "`{attr_name}` takes a bracketed list of names, e.g. `{attr_name} = [{example}]` — \
         unlike `owner`/`runbook`/`severity`/`description` it is a list, not a string, and \
         unlike `concurrency(..)`/`throttle(..)` it uses `=`, not parentheses"
    )
}

/// The bracketed body of an `activities = [...]` / `children = [...]` list.
///
/// Parsed through a dedicated [`syn::parse::Parse`] impl so the `bracketed!`
/// macro receives a real `ParseStream` binding, matching the repo's
/// `meta.value()?.parse()?` idiom.
struct DependencyList {
    items: syn::punctuated::Punctuated<DependencyItem, syn::Token![,]>,
}

impl syn::parse::Parse for DependencyList {
    fn parse(input: syn::parse::ParseStream<'_>) -> syn::Result<Self> {
        let content;
        syn::bracketed!(content in input);
        Ok(Self {
            items: content.parse_terminated(DependencyItem::parse, syn::Token![,])?,
        })
    }
}

/// One element of an `activities = [...]` / `children = [...]` list.
enum DependencyItem {
    Path(syn::Path),
    Literal(syn::LitStr),
}

impl syn::parse::Parse for DependencyItem {
    fn parse(input: syn::parse::ParseStream<'_>) -> syn::Result<Self> {
        if input.peek(syn::LitStr) {
            return input.parse().map(Self::Literal);
        }
        // Anything else must be a path. Probe with a fork, not a peek for
        // `Ident`. A qualifier like `crate::` / `self::` / `super::` is a
        // KEYWORD, not an `Ident`. A peek-based guard would reject
        // `crate::billing::charge_card` before `syn::Path` saw it. The fork
        // keeps the real stream unadvanced. So the fallback error points at
        // the offending token, not where a partial parse stopped.
        if input.fork().parse::<syn::Path>().is_ok() {
            return input.parse().map(Self::Path);
        }
        Err(input.error(
            "expected an activity/workflow name — a bare identifier (`send_email`), a path \
             (`billing::charge_card`), or a string literal (`\"send_email\"`)",
        ))
    }
}

#[allow(clippy::too_many_lines)]
fn parse_attrs(attr: TokenStream) -> syn::Result<WorkflowAttrs> {
    let mut result = WorkflowAttrs {
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        quota: None,
        max_input_bytes: None,
        owner: None,
        runbook: None,
        severity: None,
        description: None,
        allow_nondeterministic_apis: false,
        retry: None,
        mcp: false,
        mcp_hints: McpHintArgs::default(),
        declared_activities: None,
        declared_children: None,
    };

    syn::meta::parser(|meta| {
        if meta.path.is_ident("execution_timeout") {
            let value: LitStr = meta.value()?.parse()?;
            result.execution_timeout = Some(value.value());
            Ok(())
        } else if meta.path.is_ident("chain_execution_timeout") {
            let value: LitStr = meta.value()?.parse()?;
            result.chain_execution_timeout = Some(value.value());
            Ok(())
        } else if meta.path.is_ident("sla") {
            let value: LitStr = meta.value()?.parse()?;
            result.sla = Some(value.value());
            Ok(())
        } else if meta.path.is_ident("concurrency") {
            let mut key_expr: Option<String> = None;
            let mut limit: Option<u32> = None;
            let mut on_conflict: Option<String> = None;
            meta.parse_nested_meta(|inner| {
                if inner.path.is_ident("key") {
                    let value: LitStr = inner.value()?.parse()?;
                    key_expr = Some(value.value());
                    Ok(())
                } else if inner.path.is_ident("limit") {
                    let value: syn::LitInt = inner.value()?.parse()?;
                    let n: u32 = value.base10_parse()?;
                    if n == 0 {
                        return Err(inner.error("concurrency limit must be greater than zero"));
                    }
                    limit = Some(n);
                    Ok(())
                } else if inner.path.is_ident("on_conflict") {
                    let value: LitStr = inner.value()?.parse()?;
                    let raw = value.value();
                    if !matches!(raw.as_str(), "defer" | "cancel_running") {
                        return Err(syn::Error::new(
                            value.span(),
                            "concurrency on_conflict must be \"defer\" or \"cancel_running\"",
                        ));
                    }
                    on_conflict = Some(raw);
                    Ok(())
                } else {
                    Err(inner.error("expected `key`, `limit`, or `on_conflict`"))
                }
            })?;
            let key_expr = key_expr.ok_or_else(|| {
                syn::Error::new(
                    proc_macro2::Span::call_site(),
                    "concurrency requires `key = \"...\"`",
                )
            })?;
            let limit = limit.ok_or_else(|| {
                syn::Error::new(
                    proc_macro2::Span::call_site(),
                    "concurrency requires `limit = N`",
                )
            })?;
            result.concurrency = Some(ConcurrencyArgs {
                key_expr,
                limit,
                on_conflict,
            });
            Ok(())
        } else if meta.path.is_ident("debounce") {
            let mut key_expr: Option<String> = None;
            let mut window: Option<String> = None;
            let mut max_wait: Option<String> = None;
            meta.parse_nested_meta(|inner| {
                if inner.path.is_ident("key") {
                    let value: LitStr = inner.value()?.parse()?;
                    key_expr = Some(value.value());
                    Ok(())
                } else if inner.path.is_ident("window") {
                    let value: LitStr = inner.value()?.parse()?;
                    // Validate at compile time so a typo is a build error, not a
                    // registration-time panic from the emitted `.expect(...)`.
                    if !is_valid_task_duration(&value.value()) {
                        return Err(syn::Error::new_spanned(
                            &value,
                            "invalid debounce `window` duration; expected e.g. \"30s\", \"5m\", \"1h\", \"2d\"",
                        ));
                    }
                    window = Some(value.value());
                    Ok(())
                } else if inner.path.is_ident("max_wait") {
                    let value: LitStr = inner.value()?.parse()?;
                    if !is_valid_task_duration(&value.value()) {
                        return Err(syn::Error::new_spanned(
                            &value,
                            "invalid debounce `max_wait` duration; expected e.g. \"30s\", \"5m\", \"1h\", \"2d\"",
                        ));
                    }
                    max_wait = Some(value.value());
                    Ok(())
                } else {
                    Err(inner.error("expected `key`, `window`, or `max_wait`"))
                }
            })?;
            let key_expr = key_expr.ok_or_else(|| {
                syn::Error::new(
                    proc_macro2::Span::call_site(),
                    "debounce requires `key = \"...\"`",
                )
            })?;
            let window = window.ok_or_else(|| {
                syn::Error::new(
                    proc_macro2::Span::call_site(),
                    "debounce requires `window = \"...\"` (e.g. `window = \"30s\"`)",
                )
            })?;
            result.debounce = Some(DebounceArgs { key_expr, window, max_wait });
            Ok(())
        } else if meta.path.is_ident("batch") {
            let mut key_expr: Option<String> = None;
            let mut max_size: Option<u32> = None;
            let mut max_wait: Option<String> = None;
            meta.parse_nested_meta(|inner| {
                if inner.path.is_ident("key") {
                    let value: LitStr = inner.value()?.parse()?;
                    key_expr = Some(value.value());
                    Ok(())
                } else if inner.path.is_ident("max_size") {
                    let value: syn::LitInt = inner.value()?.parse()?;
                    let n: u32 = value.base10_parse()?;
                    if n == 0 {
                        return Err(inner.error("batch max_size must be greater than zero"));
                    }
                    max_size = Some(n);
                    Ok(())
                } else if inner.path.is_ident("max_wait") {
                    let value: LitStr = inner.value()?.parse()?;
                    if !is_valid_task_duration(&value.value()) {
                        return Err(syn::Error::new_spanned(
                            &value,
                            "invalid batch `max_wait` duration; expected e.g. \"30s\", \"5m\", \"1h\", \"2d\"",
                        ));
                    }
                    max_wait = Some(value.value());
                    Ok(())
                } else {
                    Err(inner.error("expected `key`, `max_size`, or `max_wait`"))
                }
            })?;
            let key_expr = key_expr.ok_or_else(|| {
                syn::Error::new(
                    proc_macro2::Span::call_site(),
                    "batch requires `key = \"...\"`",
                )
            })?;
            let max_size = max_size.ok_or_else(|| {
                syn::Error::new(
                    proc_macro2::Span::call_site(),
                    "batch requires `max_size = N`",
                )
            })?;
            let max_wait = max_wait.ok_or_else(|| {
                syn::Error::new(
                    proc_macro2::Span::call_site(),
                    "batch requires `max_wait = \"...\"` (e.g. `max_wait = \"10s\"`)",
                )
            })?;
            result.batch = Some(BatchArgs { key_expr, max_size, max_wait });
            Ok(())
        } else if meta.path.is_ident("throttle") {
            let mut rate: Option<String> = None;
            let mut burst: Option<f64> = None;
            let mut key: Option<String> = None;
            let mut schedule_to_start: Option<String> = None;
            meta.parse_nested_meta(|inner| {
                if inner.path.is_ident("rate") {
                    let value: LitStr = inner.value()?.parse()?;
                    if !is_valid_rate(&value.value()) {
                        return Err(syn::Error::new_spanned(
                            &value,
                            "invalid throttle `rate`; expected \"<count>/<unit>\" with unit s, m, or h (e.g. \"100/m\")",
                        ));
                    }
                    rate = Some(value.value());
                    Ok(())
                } else if inner.path.is_ident("burst") {
                    // Accept an integer or float literal.
                    let value: syn::Lit = inner.value()?.parse()?;
                    let n = match value {
                        syn::Lit::Int(i) => i.base10_parse::<f64>()?,
                        syn::Lit::Float(f) => f.base10_parse::<f64>()?,
                        other => {
                            return Err(syn::Error::new_spanned(
                                other,
                                "throttle `burst` must be an integer or float",
                            ))
                        }
                    };
                    if !n.is_finite() {
                        return Err(inner.error("throttle `burst` must be a finite number"));
                    }
                    if n < 1.0 {
                        return Err(inner.error(
                            "throttle `burst` must be >= 1.0 (a bucket capacity below \
                             one token can never successfully debit)",
                        ));
                    }
                    burst = Some(n);
                    Ok(())
                } else if inner.path.is_ident("key") {
                    let value: LitStr = inner.value()?.parse()?;
                    key = Some(value.value());
                    Ok(())
                } else if inner.path.is_ident("schedule_to_start") {
                    let value: LitStr = inner.value()?.parse()?;
                    if !is_valid_task_duration(&value.value()) {
                        return Err(syn::Error::new_spanned(
                            &value,
                            "invalid throttle `schedule_to_start` duration; expected e.g. \"30s\", \"5m\", \"1h\"",
                        ));
                    }
                    schedule_to_start = Some(value.value());
                    Ok(())
                } else {
                    Err(inner.error("expected `rate`, `burst`, `key`, or `schedule_to_start`"))
                }
            })?;
            let rate = rate.ok_or_else(|| {
                syn::Error::new(
                    proc_macro2::Span::call_site(),
                    "throttle requires `rate = \"...\"` (e.g. `rate = \"100/m\"`)",
                )
            })?;
            // A sub-unit rate (e.g. "0.5/s") with no explicit `burst` sets the
            // bucket capacity to that sub-one value. It can never debit a
            // token. `ThrottlePolicy::from_rate_str` rejects this at runtime.
            // By then the companion function's `.expect(...)` panics at
            // workflow registration. So reject it at compile time (issue #607).
            if burst.is_none() && rate_per_period_count(&rate) < 1.0 {
                return Err(syn::Error::new(
                    proc_macro2::Span::call_site(),
                    format!(
                        "throttle rate '{rate}' has a per-period count below 1.0; \
                         pass an explicit burst >= 1.0 to use a sub-unit rate"
                    ),
                ));
            }
            result.throttle = Some(ThrottleArgs {
                rate,
                burst,
                key,
                schedule_to_start,
            });
            Ok(())
        } else if meta.path.is_ident("quota") {
            let mut llm: [Option<u64>; 5] = [None; 5];
            let mut key_expr: Option<String> = None;
            let mut max_active_executions: Option<u32> = None;
            let mut max_history_bytes: Option<u64> = None;
            let mut max_dead_letters: Option<u32> = None;
            meta.parse_nested_meta(|inner| {
                if inner.path.is_ident("key") {
                    let value: LitStr = inner.value()?.parse()?;
                    key_expr = Some(value.value());
                    Ok(())
                } else if inner.path.is_ident("max_active_executions") {
                    // Unlike `concurrency`'s `limit`, zero is a supported value.
                    // It means "block every start for this key", not an author
                    // mistake. `QuotaPolicy::has_any_cap`'s own tests cover it.
                    let value: syn::LitInt = inner.value()?.parse()?;
                    let n: u32 = value.base10_parse()?;
                    max_active_executions = Some(n);
                    Ok(())
                } else if inner.path.is_ident("max_history_bytes") {
                    // Byte-size string (e.g. "10MiB"), validated at compile
                    // time like `#[workflow(max_input_bytes)]`. A typo is a
                    // build error, not a registration-time panic.
                    let value: LitStr = inner.value()?.parse()?;
                    let s = value.value();
                    let bytes = parse_byte_size_macro(&s).ok_or_else(|| {
                        syn::Error::new_spanned(
                            &value,
                            format!(
                                "invalid quota `max_history_bytes` byte size '{s}'; \
                                 expected format like \"10MiB\", \"512KiB\", \"4MB\""
                            ),
                        )
                    })?;
                    max_history_bytes = Some(bytes);
                    Ok(())
                } else if inner.path.is_ident("max_dead_letters") {
                    let value: syn::LitInt = inner.value()?.parse()?;
                    let n: u32 = value.base10_parse()?;
                    max_dead_letters = Some(n);
                    Ok(())
                } else if let Some(slot) = LLM_QUOTA_KEYS
                    .iter()
                    .position(|name| inner.path.is_ident(name))
                {
                    let value: syn::LitInt = inner.value()?.parse()?;
                    // The window is a `u32` of seconds. Each cap is a `u64`.
                    llm[slot] = Some(if LLM_QUOTA_KEYS[slot] == "tenant_llm_window_secs" {
                        let secs = value.base10_parse::<u32>()?;
                        // A zero window counts no spend, so the tenant caps
                        // would never refuse a step.
                        if secs == 0 {
                            return Err(syn::Error::new_spanned(
                                &value,
                                "quota `tenant_llm_window_secs` must be at least 1",
                            ));
                        }
                        u64::from(secs)
                    } else {
                        value.base10_parse::<u64>()?
                    });
                    Ok(())
                } else {
                    Err(inner.error(
                        "expected `key`, `max_active_executions`, `max_history_bytes`, \
                         `max_dead_letters`, `max_run_llm_tokens`, `max_run_llm_cost_usd_micros`, \
                         `max_tenant_llm_tokens`, `max_tenant_llm_cost_usd_micros`, or \
                         `tenant_llm_window_secs`",
                    ))
                }
            })?;
            let key_expr = key_expr.ok_or_else(|| {
                syn::Error::new(proc_macro2::Span::call_site(), "quota requires `key = \"...\"`")
            })?;
            result.quota = Some(QuotaArgs {
                key_expr,
                max_active_executions,
                llm,
                max_history_bytes,
                max_dead_letters,
            });
            Ok(())
        } else if meta.path.is_ident("allow_nondeterministic_apis") {
            result.allow_nondeterministic_apis = crate::attr_util::parse_bool_flag(&meta)?;
            Ok(())
        } else if meta.path.is_ident("max_input_bytes") {
            let value: LitStr = meta.value()?.parse()?;
            let s = value.value();
            let bytes = parse_byte_size_macro(&s).ok_or_else(|| {
                meta.error(format!(
                    "invalid byte size '{s}'; expected format like \"2MiB\", \"512KiB\", \"4MB\""
                ))
            })?;
            result.max_input_bytes = Some(bytes);
            Ok(())
        } else if meta.path.is_ident("owner") {
            // Clone-class note: this owner/runbook/severity branch trio
            // repeats verbatim in `dag::parse_attrs`. Apply a change in
            // either field, or in the severity levels, to both modules.
            //
            // Two instances only. Commit a0bfbcb touches both files once.
            // It carries no other shared edit, so neither a co-change nor
            // a missed-fix exists to cite. The merge bar needs rule of
            // three or a missed-fix. Neither applies yet, so the
            // duplication stays.
            let value: LitStr = meta.value()?.parse()?;
            result.owner = Some(value.value());
            Ok(())
        } else if meta.path.is_ident("runbook") {
            let value: LitStr = meta.value()?.parse()?;
            result.runbook = Some(value.value());
            Ok(())
        } else if meta.path.is_ident("severity") {
            let value: LitStr = meta.value()?.parse()?;
            let s = value.value();
            if s != "sev1" && s != "sev2" && s != "sev3" && s != "sev4" {
                return Err(meta.error(format!(
                    "invalid severity level: '{s}'; expected 'sev1', 'sev2', 'sev3', or 'sev4'"
                )));
            }
            result.severity = Some(s);
            Ok(())
        } else if meta.path.is_ident("description") {
            let value: LitStr = meta.value()?.parse()?;
            result.description = Some(value.value());
            Ok(())
        } else if meta.path.is_ident("retry") {
            let value: syn::Expr = meta.value()?.parse()?;
            result.retry = Some(value);
            Ok(())
        } else if meta.path.is_ident("mcp") {
            result.mcp = crate::attr_util::parse_bool_flag(&meta)?;
            Ok(())
        } else if meta.path.is_ident("reversibility") {
            reject_duplicate_hint(&meta, result.mcp_hints.reversibility.as_ref(), "reversibility")?;
            let span = meta.path.span();
            let value: LitStr = meta.value()?.parse()?;
            let class = value.value();
            if !MCP_REVERSIBILITY_CLASSES.contains(&class.as_str()) {
                return Err(syn::Error::new_spanned(
                    &value,
                    format!(
                        "invalid reversibility class: '{class}'; expected 'clean', 'residue', or 'irreversible'"
                    ),
                ));
            }
            result.mcp_hints.reversibility = Some((class, span));
            Ok(())
        } else if meta.path.is_ident("additive_only") {
            reject_duplicate_hint(&meta, result.mcp_hints.additive_only.as_ref(), "additive_only")?;
            let span = meta.path.span();
            result.mcp_hints.additive_only = Some((crate::attr_util::parse_bool_flag(&meta)?, span));
            Ok(())
        } else if meta.path.is_ident("idempotent") {
            reject_duplicate_hint(&meta, result.mcp_hints.idempotent.as_ref(), "idempotent")?;
            let span = meta.path.span();
            result.mcp_hints.idempotent = Some((crate::attr_util::parse_bool_flag(&meta)?, span));
            Ok(())
        } else if meta.path.is_ident("activities") {
            reject_duplicate_dependency_attr(&meta, result.declared_activities.as_ref(), "activities")?;
            result.declared_activities = Some(parse_dependency_list(&meta, "activities")?);
            Ok(())
        } else if meta.path.is_ident("children") {
            reject_duplicate_dependency_attr(&meta, result.declared_children.as_ref(), "children")?;
            result.declared_children = Some(parse_dependency_list(&meta, "children")?);
            Ok(())
        } else {
            Err(meta.error(
                "unsupported attribute: expected `execution_timeout`, `chain_execution_timeout`, `sla`, `concurrency`, `debounce`, `batch`, `throttle`, `quota`, `max_input_bytes`, `owner`, `runbook`, `severity`, `description`, `retry`, `mcp`, `reversibility`, `additive_only`, `idempotent`, `activities`, `children`, or `allow_nondeterministic_apis`",
            ))
        }
    })
    .parse2(attr)?;

    // Issue #3064: a hint describes the `start_{wf}` tool. A workflow that is
    // not exposed over MCP has no such tool. So an unused hint would read as a
    // class that nothing publishes. The check runs after the parse, so the
    // order of the arguments does not matter.
    if !result.mcp
        && let Some((name, span)) = result.mcp_hints.first_present()
    {
        return Err(syn::Error::new(
            span,
            format!(
                "`{name}` requires `mcp`: it describes the MCP start tool, so add `mcp` to `#[workflow(...)]`"
            ),
        ));
    }

    Ok(result)
}

/// Whether the workflow's `Result<_, E>` error type `E` names `WorkflowFailure`
/// (issue #767). Mirrors `activity.rs::activity_returns_activity_failure`.
///
/// Detection is by the error type's **last path segment ident** (`== "WorkflowFailure"`,
/// with or without a `failure::` / `autumn_harvest::failure::` prefix), mirroring
/// `activity_returns_activity_failure`. So a `use` alias or a rename of the type
/// is not detected, and falls back to the `.to_string()` path. This documented
/// limitation matches the activity precedent.
fn workflow_returns_workflow_failure(output: &syn::ReturnType) -> bool {
    let syn::ReturnType::Type(_, ty) = output else {
        return false;
    };
    let syn::Type::Path(type_path) = &**ty else {
        return false;
    };
    let Some(last) = type_path.path.segments.last() else {
        return false;
    };
    if last.ident != "Result" {
        return false;
    }
    let syn::PathArguments::AngleBracketed(args) = &last.arguments else {
        return false;
    };
    // Second generic argument is the error type.
    let Some(syn::GenericArgument::Type(syn::Type::Path(err_path))) = args.args.iter().nth(1)
    else {
        return false;
    };
    err_path
        .path
        .segments
        .last()
        .is_some_and(|seg| seg.ident == "WorkflowFailure")
}

// ---------------------------------------------------------------------------
// Main macro
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
pub fn workflow_macro(attr: TokenStream, item: TokenStream) -> TokenStream {
    let attrs = match parse_attrs(attr) {
        Ok(a) => a,
        Err(e) => return e.to_compile_error(),
    };

    let input_fn: ItemFn = match syn::parse2(item) {
        Ok(f) => f,
        Err(e) => return e.to_compile_error(),
    };

    if input_fn.sig.asyncness.is_none() {
        return syn::Error::new_spanned(
            input_fn.sig.fn_token,
            "#[workflow] functions must be async",
        )
        .to_compile_error();
    }

    let mut warnings_tokens = quote! {};

    let ctx_param_name = if let Some(syn::FnArg::Typed(pat_type)) = input_fn.sig.inputs.first() {
        if let syn::Pat::Ident(pat_ident) = &*pat_type.pat {
            Some(pat_ident.ident.to_string())
        } else {
            None
        }
    } else {
        None
    };

    if !attrs.allow_nondeterministic_apis {
        use syn::visit::Visit as _;
        let catalog = crate::determinism_lint::load_catalog_metadata();
        let mut visitor = crate::determinism_lint::DeterminismVisitor::new(catalog);
        visitor.context_param_name = ctx_param_name;
        visitor.visit_item_fn(&input_fn);

        let mut errors = Vec::new();
        for finding in visitor.findings {
            if finding.severity == "HardBlocker" {
                let compile_msg = format!(
                    "[{}] Workflow determinism violation: {}\nAlternative: {}",
                    finding.rule_id, finding.message, finding.alternative
                );
                errors.push(syn::Error::new(finding.span, compile_msg));
            } else if finding.severity == "Warning" {
                let warn_msg = format!(
                    "[{}] Workflow determinism warning: {}\nAlternative: {}",
                    finding.rule_id, finding.message, finding.alternative
                );
                let span = finding.span;
                let warn_tokens = quote::quote_spanned! { span =>
                    const _: () = {
                        #[deprecated(since = "0.3.0", note = #warn_msg)]
                        fn determinism_warning() {}
                        fn trigger() {
                            determinism_warning();
                        }
                    };
                };
                warnings_tokens.extend(warn_tokens);
            }
        }

        if !errors.is_empty() {
            let mut compile_errors = quote! {};
            for err in errors {
                compile_errors.extend(err.to_compile_error());
            }
            return quote! {
                #warnings_tokens
                #input_fn
                #compile_errors
            };
        }
    }

    let fn_name = &input_fn.sig.ident;
    let fn_name_str = fn_name.to_string();
    let companion_name = format_ident!("__autumn_workflow_info_{fn_name}");
    let public_info_name = format_ident!("{fn_name}_info");
    // `quote!` does not interpolate inside `///`, so build the doc line here.
    let info_doc_example =
        format!(" let result = ctx.spawn_child_workflow(&{public_info_name}(), input).await?;");

    // Collect parameter names after the first (ctx is first, rest are inputs).
    let params: Vec<_> = input_fn.sig.inputs.iter().skip(1).collect();
    let param_names: Vec<_> = crate::attr_util::param_idents(&params);
    if let Some(pt) = crate::attr_util::first_non_ident_param(&params) {
        return syn::Error::new_spanned(
            &pt.pat,
            "#[workflow] input parameters must be plain identifiers, so `_` and \
             destructuring patterns are not supported; name the parameter, for \
             example `_input: ()` (the leading underscore silences the unused warning)",
        )
        .to_compile_error();
    }

    // A `Result<_, WorkflowFailure>` error goes through `WorkflowFailure`'s
    // `IntoWorkflowErrorString` impl. The engine then recovers the typed
    // `error_type` / `details` / `non_retryable` from the wire envelope. Other
    // error types keep the legacy `.to_string()` path unchanged.
    let returns_workflow_failure = workflow_returns_workflow_failure(&input_fn.sig.output);
    let encode_err = if returns_workflow_failure {
        quote! {
            |e| ::autumn_harvest::failure::IntoWorkflowErrorString::into_workflow_error_payload(e)
        }
    } else {
        quote! { |e| e.to_string() }
    };

    let dispatch = crate::attr_util::build_handler_dispatch(
        fn_name,
        &param_names,
        &format_ident!("input"),
        &quote! { ctx },
        &quote! { .await },
        &encode_err,
    );

    let execution_timeout_expr = attrs.execution_timeout.as_deref().map_or_else(
        || quote! { None },
        |s| quote! { ::autumn_harvest::task_duration(#s) },
    );

    // Emit chain_execution_timeout as Option<Duration> (issue #617).
    let chain_execution_timeout_expr = attrs.chain_execution_timeout.as_deref().map_or_else(
        || quote! { None },
        |s| quote! { ::autumn_harvest::task_duration(#s) },
    );

    // Emit sla as Option<Duration> (issue #487).
    let sla_expr = attrs.sla.as_deref().map_or_else(
        || quote! { None },
        |s| quote! { ::autumn_harvest::task_duration(#s) },
    );

    let concurrency_expr = match attrs.concurrency {
        None => quote! { ::std::option::Option::None },
        Some(ConcurrencyArgs {
            key_expr,
            limit,
            on_conflict,
        }) => {
            let policy = quote! {
                ::autumn_harvest::concurrency::ConcurrencyPolicy::new(#key_expr, #limit)
            };
            // Only emit `.with_on_conflict(..)` when the author asked for a
            // non-default strategy, so the omitted case stays byte-identical.
            let policy = match on_conflict.as_deref() {
                Some("cancel_running") => quote! {
                    #policy.with_on_conflict(
                        ::autumn_harvest::concurrency::ConcurrencyOnConflict::CancelRunning,
                    )
                },
                _ => policy,
            };
            quote! { ::std::option::Option::Some(#policy) }
        }
    };

    // Emit debounce as Option<DebouncePolicy> (issue #499).
    let debounce_expr = match attrs.debounce {
        None => quote! { ::std::option::Option::None },
        Some(DebounceArgs {
            key_expr,
            window,
            max_wait,
        }) => {
            let max_wait_expr = max_wait.map_or_else(
                || quote! { ::std::option::Option::None },
                |s| {
                    quote! {
                        ::std::option::Option::Some(
                            ::autumn_harvest::task_duration(#s)
                                .expect("debounce max_wait must be a valid duration string")
                        )
                    }
                },
            );
            quote! {
                ::std::option::Option::Some(
                    ::autumn_harvest::debounce::DebouncePolicy {
                        key_expr: #key_expr,
                        window: ::autumn_harvest::task_duration(#window)
                            .expect("debounce window must be a valid duration string"),
                        max_wait: #max_wait_expr,
                    }
                )
            }
        }
    };

    // Emit batch as Option<BatchPolicy> (issue #518).
    let batch_expr = match attrs.batch {
        None => quote! { ::std::option::Option::None },
        Some(BatchArgs {
            key_expr,
            max_size,
            max_wait,
        }) => {
            quote! {
                ::std::option::Option::Some(
                    ::autumn_harvest::event_batch::BatchPolicy {
                        key_expr: #key_expr.to_string(),
                        max_size: #max_size as usize,
                        max_wait: ::autumn_harvest::task_duration(#max_wait)
                            .expect("batch max_wait must be a valid duration string"),
                    }
                )
            }
        }
    };

    // Emit throttle as Option<ThrottlePolicy> (issue #607). All parsing is
    // delegated to the core `from_rate_str` (single source of truth); the rate
    // and durations are already compile-time validated above.
    let throttle_expr = match attrs.throttle {
        None => quote! { ::std::option::Option::None },
        Some(ThrottleArgs {
            rate,
            burst,
            key,
            schedule_to_start,
        }) => {
            let burst_expr = burst.map_or_else(
                || quote! { ::std::option::Option::None },
                |b| quote! { ::std::option::Option::Some(#b) },
            );
            let key_expr = key.as_deref().map_or_else(
                || quote! { ::std::option::Option::None },
                |k| quote! { ::std::option::Option::Some(#k) },
            );
            let sts_expr = schedule_to_start.as_deref().map_or_else(
                || quote! { ::std::option::Option::None },
                |s| {
                    quote! {
                        ::std::option::Option::Some(
                            ::autumn_harvest::task_duration(#s)
                                .expect("throttle schedule_to_start must be a valid duration string")
                        )
                    }
                },
            );
            quote! {
                ::std::option::Option::Some(
                    ::autumn_harvest::throttle::ThrottlePolicy::from_rate_str(
                        #rate, #burst_expr, #key_expr, #sts_expr,
                    )
                    .expect("throttle rate must be a valid rate string")
                )
            }
        }
    };

    // Emit quota as Option<QuotaPolicy> (issue #946). `max_history_bytes` is
    // a `u64` already validated at compile time by `parse_byte_size_macro`. So
    // it needs no runtime `.expect(...)`, unlike `throttle`/`debounce`. Those
    // defer duration parsing to `::autumn_harvest::task_duration`.
    let quota_expr = match attrs.quota {
        None => quote! { ::std::option::Option::None },
        Some(QuotaArgs {
            key_expr,
            max_active_executions,
            llm,
            max_history_bytes,
            max_dead_letters,
        }) => {
            let mut policy = quote! {
                ::autumn_harvest::quota::QuotaPolicy::new(#key_expr)
            };
            if let Some(n) = max_active_executions {
                policy = quote! { #policy.with_max_active_executions(#n) };
            }
            if let Some(b) = max_history_bytes {
                policy = quote! { #policy.with_max_history_bytes(#b) };
            }
            if let Some(n) = max_dead_letters {
                policy = quote! { #policy.with_max_dead_letters(#n) };
            }
            for (name, value) in LLM_QUOTA_KEYS.iter().zip(llm) {
                let Some(value) = value else { continue };
                let setter = quote::format_ident!("with_{}", name);
                policy = if *name == "tenant_llm_window_secs" {
                    let secs = u32::try_from(value).unwrap_or(u32::MAX);
                    quote! { #policy.#setter(#secs) }
                } else {
                    quote! { #policy.#setter(#value) }
                };
            }
            quote! { ::std::option::Option::Some(#policy) }
        }
    };

    let max_input_bytes_expr = attrs
        .max_input_bytes
        .map_or_else(|| quote! { None }, |b| quote! { Some(#b) });

    let description_expr = attrs.description.as_deref().map_or_else(
        || quote! { ::std::option::Option::None },
        |s| quote! { ::std::option::Option::Some(#s) },
    );

    // Emit retry_policy as Option<RetryPolicy> (issue #523).
    let retry_policy_expr = attrs.retry.as_ref().map_or_else(
        || quote! { ::std::option::Option::None },
        |expr| quote! { ::std::option::Option::Some(#expr) },
    );

    let camel_name = crate::to_pascal_case(&fn_name_str);
    let stub_name = format_ident!("{}Stub", camel_name);
    let ok_type = crate::extract_ok_type(&input_fn.sig.output);

    let serialize_args = if param_names.is_empty() {
        quote! { ::autumn_harvest::serde_json::Value::Null }
    } else if param_names.len() == 1 {
        let name = &param_names[0];
        quote! { ::autumn_harvest::serde_json::to_value(&#name).map_err(::autumn_harvest::error::HarvestError::Serialization)? }
    } else {
        quote! { ::autumn_harvest::serde_json::to_value((#(&#param_names),*)).map_err(::autumn_harvest::error::HarvestError::Serialization)? }
    };

    let owner_expr = attrs
        .owner
        .as_deref()
        .map_or_else(|| quote! { None }, |s| quote! { Some(#s) });
    let runbook_url_expr = attrs
        .runbook
        .as_deref()
        .map_or_else(|| quote! { None }, |s| quote! { Some(#s) });
    let severity_expr = attrs
        .severity
        .as_deref()
        .map_or_else(|| quote! { None }, |s| quote! { Some(#s) });

    let mcp = attrs.mcp;
    let mcp_expr = quote! { #mcp };
    let mcp_hints_expr = attrs.mcp_hints.to_tokens();

    // Issue #802: lower each declaration to a promoted `&'static [&'static str]`.
    // The array of string literals is a constant expression, so rvalue static
    // promotion gives it `'static` without an allocation — keeping `WorkflowInfo`
    // clone-cheap.
    let declared_activities_expr = declaration_expr(attrs.declared_activities.as_deref());
    let declared_children_expr = declaration_expr(attrs.declared_children.as_deref());

    // Shared by `start_with_options` and `signal_with_start` below, which
    // read both fields identically (see `optional_duration_tokens`'s
    // doc comment). An operator override in the client cache wins over the
    // declared value (issue #2387).
    let stub_execution_timeout_tokens = crate::attr_util::optional_duration_tokens(
        "execution_timeout",
        &quote! {
            opts.execution_timeout
                .or(client.apply_run_defaults(info.name, info.execution_timeout, info.sla).0)
        },
    );
    let stub_max_execution_timeout_ceiling_tokens = crate::attr_util::optional_duration_tokens(
        "max_execution_timeout_ceiling",
        &quote! { client.max_workflow_execution_timeout() },
    );
    // Shared by `start_with_options` and `signal_with_start` (issue #2406).
    // `update.rs` resolves the same values for `update_with_start` (issue
    // #2511). The operator override of the chain cap wins.
    let stub_chain_execution_timeout_tokens = crate::attr_util::optional_duration_tokens(
        "chain_execution_timeout",
        &quote! { client.apply_chain_run_default(info.name, info.chain_execution_timeout) },
    );
    let stub_max_workflow_chain_timeout_ceiling_tokens = crate::attr_util::optional_duration_tokens(
        "max_workflow_chain_timeout_ceiling",
        &quote! { client.max_workflow_chain_timeout() },
    );

    quote! {
        #warnings_tokens
        #input_fn

        #[doc(hidden)]
        pub fn #companion_name() -> ::autumn_harvest::WorkflowInfo {
            ::autumn_harvest::WorkflowInfo {
                name: #fn_name_str,
                module: module_path!(),
                handler: |ctx, input| {
                    ::std::boxed::Box::pin(async move {
                        #dispatch
                    })
                },
                execution_timeout: #execution_timeout_expr,
                chain_execution_timeout: #chain_execution_timeout_expr,
                sla: #sla_expr,
                concurrency: #concurrency_expr,
                debounce: #debounce_expr,
                batch: #batch_expr,
                throttle: #throttle_expr,
                quota: #quota_expr,
                max_input_bytes: #max_input_bytes_expr,
                owner: #owner_expr,
                runbook_url: #runbook_url_expr,
                severity: #severity_expr,
                description: #description_expr,
                input_schema: ::std::option::Option::None,
                output_schema: ::std::option::Option::None,
                error_schema: ::std::option::Option::None,
                retry_policy: #retry_policy_expr,
                mcp: #mcp_expr,
                mcp_hints: #mcp_hints_expr,
                declared_activities: #declared_activities_expr,
                declared_children: #declared_children_expr,
            }
        }

        /// Returns the [`::autumn_harvest::WorkflowInfo`] for this workflow.
        ///
        /// Pass to typed dispatch helpers on [`::autumn_harvest::WorkflowContext`]:
        ///
        /// ```text
        #[doc = #info_doc_example]
        /// ```
        pub fn #public_info_name() -> ::autumn_harvest::WorkflowInfo {
            #companion_name()
        }

        ::autumn_harvest::cfg_db! {
            /// Zero-cost typed client stub for the workflow.
            #[derive(Debug, Clone, Copy)]
            pub struct #stub_name;

            impl #stub_name {
                /// Get the WorkflowInfo for this workflow.
                pub fn info() -> ::autumn_harvest::WorkflowInfo {
                    #companion_name()
                }

                /// Start this workflow using default options and return an awaitable typed handle.
                pub async fn start(
                    conn: &mut ::autumn_harvest::diesel_async::AsyncPgConnection,
                    client: &::autumn_harvest::WorkflowHandleClient,
                    workflow_id: impl Into<::std::string::String>,
                    #(#params,)*
                ) -> ::autumn_harvest::HarvestResult<::autumn_harvest::TypedWorkflowHandle<#ok_type>> {
                    Self::start_with_options(
                        conn,
                        client,
                        workflow_id,
                        #(#param_names,)*
                        ::std::default::Default::default()
                    ).await
                }

                /// Start this workflow with custom options and return an awaitable typed handle.
                pub async fn start_with_options(
                    conn: &mut ::autumn_harvest::diesel_async::AsyncPgConnection,
                    client: &::autumn_harvest::WorkflowHandleClient,
                    workflow_id: impl Into<::std::string::String>,
                    #(#params,)*
                    opts: ::autumn_harvest::TypedStartOptions,
                ) -> ::autumn_harvest::HarvestResult<::autumn_harvest::TypedWorkflowHandle<#ok_type>> {
                    let workflow_id = workflow_id.into();
                    let input = #serialize_args;
                    let info = #public_info_name();
                    // Issue #499: only the HTTP start route
                    // (`POST /workflows/{name}/start`) admits a debounced start.
                    // That route has the registry + shard-router context the gate
                    // needs. It routes the pending record onto the *debounce-key's*
                    // shard. It resolves the effective start options (SLA/timeout
                    // defaults + server ceilings, operator metadata). It enforces
                    // the input cap, rejects `start_at`/`delay`, and preserves
                    // idempotent retries.
                    //
                    // The typed stub cannot do that correctly. It receives only
                    // the workflow_id-derived `conn`, not the debounce-key shard's
                    // connection, and has no registry handle. A deferred debounced
                    // start also has no exec_id-keyed handle to return. So reject
                    // early with a pointer to the HTTP route. Do not bypass the
                    // policy or admit onto the wrong shard. The same rationale
                    // covers the throttle and batch checks of
                    // `reject_if_admission_may_defer`.
                    info.reject_if_admission_may_defer(&input)?;
                    if opts.batch.is_some() {
                        return ::std::result::Result::Err(
                            ::autumn_harvest::error::HarvestError::Config(::std::format!(
                                "workflow '{0}' start request specified a batch policy; batched starts \
                                 must use the HTTP start route POST /workflows/{0}/start \
                                 (the typed client cannot express a deferred batched start)",
                                info.name,
                            )),
                        );
                    }
                    let exec_id = opts.exec_id.unwrap_or_else(|| {
                        let shard = client.pick_shard_for_new_workflow(info.name, &workflow_id);
                        ::autumn_harvest::types::ExecutionId::new_for_shard(shard)
                    });

                    // Issue #2407: an operator override wins over the declared limit.
                    let (concurrency_key, concurrency_limit, concurrency_on_conflict) = if let Some(ref policy) = client.apply_concurrency_run_default(info.name, info.concurrency) {
                        let key = ::autumn_harvest::concurrency::resolve_concurrency_key(&policy.key_expr, &input);
                        (key, Some(policy.limit), policy.on_conflict)
                    } else {
                        (None, None, ::autumn_harvest::concurrency::ConcurrencyOnConflict::Defer)
                    };

                    let execution_timeout = #stub_execution_timeout_tokens;

                    let max_execution_timeout_ceiling = #stub_max_execution_timeout_ceiling_tokens;

                    // Chain-scoped lifetime cap (issue #617). Resolved from the
                    // workflow-type default and the fleet-wide ceiling, at parity
                    // with the per-run `execution_timeout` above.
                    let chain_execution_timeout = #stub_chain_execution_timeout_tokens;
                    let max_workflow_chain_timeout_ceiling = #stub_max_workflow_chain_timeout_ceiling_tokens;

                    let max_workflow_start_delay = {
                        let ceiling_chrono = ::autumn_harvest::time::from_std_bounded(client.max_workflow_start_delay())
                            .ok_or_else(|| ::autumn_harvest::error::HarvestError::Config(
                                "max_workflow_start_delay ceiling exceeds the duration range".to_string()
                            ))?;
                        let requested_chrono = opts.max_workflow_start_delay.unwrap_or(ceiling_chrono);
                        requested_chrono.min(ceiling_chrono)
                    };

                    let params = ::autumn_harvest::execution::StartWorkflowParams {
                        parent_id: opts.parent_id,
                        execution_timeout,
                        memo: opts.memo,
                        search_attrs: opts.search_attrs,
                        reuse_policy: opts.reuse_policy.unwrap_or(::autumn_harvest::types::WorkflowIdReusePolicy::AllowDuplicate),
                        trace_context: opts.trace_context,
                        max_execution_timeout_ceiling,
                        chain_execution_timeout,
                        max_workflow_chain_timeout_ceiling,
                        concurrency_key,
                        concurrency_limit,
                        concurrency_on_conflict,
                        priority: opts.priority.unwrap_or_default(),
                        fairness_key: opts.fairness_key,
                        max_workflow_input_bytes: client.max_workflow_input_bytes(info.max_input_bytes),
                        start_at: opts.start_at,
                        delay: opts.delay,
                        max_workflow_start_delay: ::std::option::Option::Some(max_workflow_start_delay),
                        owner: info.owner,
                        runbook_url: info.runbook_url,
                        severity: info.severity,
                        context_headers: opts.context_headers,
                        sla: opts.sla
                            .or(client.apply_run_defaults(info.name, info.execution_timeout, info.sla).1)
                            .and_then(::autumn_harvest::time::from_std_bounded),
                        workflow_retry_policy: info.retry_policy.clone(),
                        max_workflow_attempts_ceiling: client.max_workflow_attempts(),
                        start_source: ::autumn_harvest::types::StartSource::Api,
                        tenant: opts.tenant.as_deref(),
                        ..::autumn_harvest::execution::StartWorkflowParams::new(
                            info.name,
                            &workflow_id,
                            exec_id,
                            input,
                            opts.queue_name.as_deref().unwrap_or("default"),
                        )
                    };

                    let started = client.start_or_load(conn, params).await?;
                    Ok(::autumn_harvest::TypedWorkflowHandle::new(started.handle))
                }

                /// Atomically start a workflow and queue a signal, or attach the signal to a running execution.
                pub async fn signal_with_start<S>(
                    conn: &mut ::autumn_harvest::diesel_async::AsyncPgConnection,
                    client: &::autumn_harvest::WorkflowHandleClient,
                    workflow_id: impl Into<::std::string::String>,
                    #(#params,)*
                    signal_name: impl Into<::std::string::String>,
                    signal_payload: S,
                    opts: ::autumn_harvest::TypedSignalWithStartOptions,
                ) -> ::autumn_harvest::HarvestResult<::autumn_harvest::TypedWorkflowHandle<#ok_type>>
                where
                    S: ::autumn_harvest::serde::Serialize,
                {
                    let workflow_id = workflow_id.into();
                    let input = #serialize_args;
                    let info = #public_info_name();
                    // Issue #499: only the HTTP start route admits a debounced
                    // start (see `start_with_options` for the rationale). The typed
                    // client must not start or signal-with-start a debounced
                    // workflow. It cannot route to the debounce-key shard or admit
                    // through the gate. Reject with a pointer to HTTP. The same
                    // rationale covers the throttle and batch checks of
                    // `reject_if_admission_may_defer`.
                    info.reject_if_admission_may_defer(&input)?;
                    let exec_id = opts.exec_id.unwrap_or_else(|| {
                        let shard = client.pick_shard_for_new_workflow(info.name, &workflow_id);
                        ::autumn_harvest::types::ExecutionId::new_for_shard(shard)
                    });

                    // Issue #2407: an operator override wins over the declared limit.
                    let (concurrency_key, concurrency_limit, concurrency_on_conflict) = if let Some(ref policy) = client.apply_concurrency_run_default(info.name, info.concurrency) {
                        let key = ::autumn_harvest::concurrency::resolve_concurrency_key(&policy.key_expr, &input);
                        (key, Some(policy.limit), policy.on_conflict)
                    } else {
                        (None, None, ::autumn_harvest::concurrency::ConcurrencyOnConflict::Defer)
                    };

                    let execution_timeout = #stub_execution_timeout_tokens;

                    let max_execution_timeout_ceiling = #stub_max_execution_timeout_ceiling_tokens;

                    // Chain-scoped lifetime cap (issues #617 and #2406): the type
                    // value, the operator override and the fleet chain ceiling.
                    let chain_execution_timeout = #stub_chain_execution_timeout_tokens;
                    let max_workflow_chain_timeout_ceiling = #stub_max_workflow_chain_timeout_ceiling_tokens;

                    let payload = ::autumn_harvest::serde_json::to_value(&signal_payload)
                        .map_err(::autumn_harvest::error::HarvestError::Serialization)?;

                    let params = ::autumn_harvest::execution::SignalWithStartParams {
                        workflow_name: info.name,
                        workflow_id: &workflow_id,
                        exec_id,
                        input,
                        parent_id: opts.parent_id,
                        queue_name: opts.queue_name.as_deref().unwrap_or("default"),
                        execution_timeout,
                        memo: opts.memo,
                        search_attrs: opts.search_attrs,
                        reuse_policy: opts.reuse_policy.unwrap_or(::autumn_harvest::types::WorkflowIdReusePolicy::AllowDuplicate),
                        trace_context: opts.trace_context,
                        max_execution_timeout_ceiling,
                        // Chain-scoped lifetime cap (issues #617 and #2406), as in
                        // `start_with_options` and the HTTP signal-with-start route.
                        chain_execution_timeout,
                        max_workflow_chain_timeout_ceiling,
                        concurrency_key,
                        concurrency_limit,
                        concurrency_on_conflict,
                        signal_name: &signal_name.into(),
                        signal_payload: payload,
                        idempotency_key: opts.idempotency_key,
                        max_workflow_input_bytes: client.max_workflow_input_bytes(info.max_input_bytes),
                        max_signal_payload_bytes: opts.max_signal_payload_bytes.unwrap_or_else(|| client.max_signal_payload_bytes()),
                        owner: info.owner,
                        runbook_url: info.runbook_url,
                        severity: info.severity,
                        context_headers: opts.context_headers,
                        sla: opts.sla
                            .or(client.apply_run_defaults(info.name, info.execution_timeout, info.sla).1)
                            .and_then(::autumn_harvest::time::from_std_bounded),
                        // Typed stubs already reject debounced workflows up front.
                        reject_fresh_if_debounced: false,
                        workflow_retry_policy: info.retry_policy
                            .and_then(|p| ::autumn_harvest::serde_json::to_value(&p).ok()),
                        max_workflow_attempts_ceiling: client.max_workflow_attempts(),
                        // Schema validation (issue #373) belongs to the HTTP-JSON
                        // boundary only. Rust's type system already checks a typed
                        // stub caller's `input: I`. Every other `validate_input`
                        // call site is in the HTTP handlers.
                        workflow_info: None,
                        start_source_override: None,
                        start_source_ref_override: None,
                        tenant: opts.tenant.as_deref(),
                    };

                    let outcome = ::autumn_harvest::execution::signal_with_start_workflow_execution(conn, params).await?;
                    Ok(::autumn_harvest::TypedWorkflowHandle::new(client.handle(outcome.exec_id)))
                }
            }
        }
    }
}

#[cfg(test)]
mod duration_validation_tests {
    use super::is_valid_task_duration;

    #[test]
    fn accepts_valid_durations() {
        for s in ["30s", "5m", "1h", "2d", "1h30m", "90s", "0s5s"] {
            assert!(is_valid_task_duration(s), "should accept '{s}'");
        }
    }

    #[test]
    fn rejects_invalid_durations() {
        // empty, zero, unknown unit, missing unit, trailing digits, garbage.
        for s in [
            "", "0s", "0", "5minutes", "5", "30", "abc", "5x", "-5s", "5s ",
        ] {
            // note: "5s " has a trailing space which task_duration tolerates, so
            // exclude it from the reject set below by testing it separately.
            if s == "5s " {
                assert!(is_valid_task_duration(s), "trailing space is tolerated");
                continue;
            }
            assert!(!is_valid_task_duration(s), "should reject '{s}'");
        }
    }
}

#[cfg(test)]
mod rate_validation_tests {
    use super::is_valid_rate;

    #[test]
    fn accepts_valid_rates() {
        for s in ["100/m", "1/s", "3600/h", "0.5/s"] {
            assert!(is_valid_rate(s), "should accept '{s}'");
        }
    }

    #[test]
    fn rejects_invalid_rates() {
        for s in [
            "100",
            "abc/m",
            "100/x",
            "0/m",
            "-5/m",
            "inf/m",
            "infinity/s",
            "-inf/m",
            "nan/m",
        ] {
            assert!(!is_valid_rate(s), "should reject '{s}'");
        }
    }
}

// ── Dispatch-block characterization tests (issue #1632) ─────────────────────
//
// `workflow_macro` builds its dispatch block with
// `attr_util::build_handler_dispatch`. These tests pin the generated block for
// 0, 1, and many non-`ctx` params. They cover a plain return type and a
// `WorkflowFailure` return type.
#[cfg(test)]
mod dispatch_characterization_tests {
    use super::workflow_macro;
    use quote::quote;

    /// Isolate the `async move { ... }` dispatch body from `#companion_name`'s
    /// `handler` closure, ignoring the module-normalized whitespace `quote!`'s
    /// `Display` impl already collapses. Brace-depth walk, mirroring
    /// `query.rs`'s `extract_impl_body`.
    fn extract_dispatch_body(full: &str) -> String {
        let marker = "Box :: pin (async move {";
        let start = full
            .find(marker)
            .unwrap_or_else(|| panic!("no dispatch marker in generated output:\n{full}"))
            + marker.len();
        let mut depth = 1i32;
        let bytes = full.as_bytes();
        let mut i = start;
        while i < bytes.len() && depth > 0 {
            match bytes[i] as char {
                '{' => depth += 1,
                '}' => depth -= 1,
                _ => {}
            }
            i += 1;
        }
        full[start..i - 1].trim().to_string()
    }

    fn generate(item: proc_macro2::TokenStream) -> String {
        workflow_macro(quote! {}, item).to_string()
    }

    const WORKFLOW_DISPATCH_0_LEGACY: &str = "let result = my_workflow (ctx) . await ; result . map_err (| e | e . to_string ()) . and_then (| v | { :: autumn_harvest :: serde_json :: to_value (v) . map_err (| e | e . to_string ()) })";
    const WORKFLOW_DISPATCH_0_TYPED: &str = "let result = my_workflow (ctx) . await ; result . map_err (| e | :: autumn_harvest :: failure :: IntoWorkflowErrorString :: into_workflow_error_payload (e)) . and_then (| v | { :: autumn_harvest :: serde_json :: to_value (v) . map_err (| e | e . to_string ()) })";
    const WORKFLOW_DISPATCH_1_LEGACY: &str = "let n = :: autumn_harvest :: serde_json :: from_value (input) . map_err (| e | e . to_string ()) ? ; let result = my_workflow (ctx , n) . await ; result . map_err (| e | e . to_string ()) . and_then (| v | { :: autumn_harvest :: serde_json :: to_value (v) . map_err (| e | e . to_string ()) })";
    const WORKFLOW_DISPATCH_1_TYPED: &str = "let n = :: autumn_harvest :: serde_json :: from_value (input) . map_err (| e | e . to_string ()) ? ; let result = my_workflow (ctx , n) . await ; result . map_err (| e | :: autumn_harvest :: failure :: IntoWorkflowErrorString :: into_workflow_error_payload (e)) . and_then (| v | { :: autumn_harvest :: serde_json :: to_value (v) . map_err (| e | e . to_string ()) })";
    const WORKFLOW_DISPATCH_N_LEGACY: &str = "let __args : :: autumn_harvest :: serde_json :: Value = input ; let a = :: autumn_harvest :: serde_json :: from_value (__args [0] . clone ()) . map_err (| e | e . to_string ()) ? ; let b = :: autumn_harvest :: serde_json :: from_value (__args [1] . clone ()) . map_err (| e | e . to_string ()) ? ; let result = my_workflow (ctx , a , b) . await ; result . map_err (| e | e . to_string ()) . and_then (| v | { :: autumn_harvest :: serde_json :: to_value (v) . map_err (| e | e . to_string ()) })";
    const WORKFLOW_DISPATCH_N_TYPED: &str = "let __args : :: autumn_harvest :: serde_json :: Value = input ; let a = :: autumn_harvest :: serde_json :: from_value (__args [0] . clone ()) . map_err (| e | e . to_string ()) ? ; let b = :: autumn_harvest :: serde_json :: from_value (__args [1] . clone ()) . map_err (| e | e . to_string ()) ? ; let result = my_workflow (ctx , a , b) . await ; result . map_err (| e | :: autumn_harvest :: failure :: IntoWorkflowErrorString :: into_workflow_error_payload (e)) . and_then (| v | { :: autumn_harvest :: serde_json :: to_value (v) . map_err (| e | e . to_string ()) })";

    #[test]
    fn zero_params_legacy_error_dispatch_is_pinned() {
        let out = generate(quote! {
            async fn my_workflow(ctx: &WorkflowContext) -> Result<u32, String> {
                Ok(1)
            }
        });
        assert_eq!(extract_dispatch_body(&out), WORKFLOW_DISPATCH_0_LEGACY);
    }

    #[test]
    fn zero_params_typed_failure_dispatch_is_pinned() {
        let out = generate(quote! {
            async fn my_workflow(ctx: &WorkflowContext) -> Result<u32, WorkflowFailure> {
                Ok(1)
            }
        });
        assert_eq!(extract_dispatch_body(&out), WORKFLOW_DISPATCH_0_TYPED);
    }

    #[test]
    fn one_param_legacy_error_dispatch_is_pinned() {
        let out = generate(quote! {
            async fn my_workflow(ctx: &WorkflowContext, n: u32) -> Result<u32, String> {
                Ok(n)
            }
        });
        assert_eq!(extract_dispatch_body(&out), WORKFLOW_DISPATCH_1_LEGACY);
    }

    #[test]
    fn one_param_typed_failure_dispatch_is_pinned() {
        let out = generate(quote! {
            async fn my_workflow(ctx: &WorkflowContext, n: u32) -> Result<u32, WorkflowFailure> {
                Ok(n)
            }
        });
        assert_eq!(extract_dispatch_body(&out), WORKFLOW_DISPATCH_1_TYPED);
    }

    #[test]
    fn multi_param_legacy_error_dispatch_is_pinned() {
        let out = generate(quote! {
            async fn my_workflow(ctx: &WorkflowContext, a: u32, b: u32) -> Result<u32, String> {
                Ok(a + b)
            }
        });
        assert_eq!(extract_dispatch_body(&out), WORKFLOW_DISPATCH_N_LEGACY);
    }

    #[test]
    fn multi_param_typed_failure_dispatch_is_pinned() {
        let out = generate(quote! {
            async fn my_workflow(ctx: &WorkflowContext, a: u32, b: u32) -> Result<u32, WorkflowFailure> {
                Ok(a + b)
            }
        });
        assert_eq!(extract_dispatch_body(&out), WORKFLOW_DISPATCH_N_TYPED);
    }
}

#[cfg(test)]
mod info_doc_tests {
    use super::workflow_macro;
    use quote::quote;

    fn generate() -> String {
        workflow_macro(
            quote! {},
            quote! {
                async fn onboarding(ctx: &WorkflowContext, user_id: i64) -> HarvestResult<()> {
                    Ok(())
                }
            },
        )
        .to_string()
    }

    #[test]
    fn info_doc_names_the_generated_info_fn() {
        let out = generate();
        assert!(
            out.contains(
                "let result = ctx.spawn_child_workflow(&onboarding_info(), input).await?;"
            ),
            "the doc example must name the real info fn:\n{out}"
        );
    }

    #[test]
    fn info_doc_has_no_uninterpolated_variable() {
        assert!(!generate().contains("#public_info_name"));
    }

    #[test]
    fn info_doc_example_is_never_compiled() {
        // A fragment uses `ctx` and `input`, which a doctest does not define.
        // `cargo test -- --include-ignored` compiles `ignore` fences.
        let out = generate();
        assert!(out.contains("```text"), "{out}");
        assert!(!out.contains("```rust,ignore"), "{out}");
    }
}
